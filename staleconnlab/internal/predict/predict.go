// Package predict 根据网关、上游、中间设备的超时配置和流量间隔分布，
// 在实验运行前推演每个上游的复用撞车概率和错误比例。推演是解析近似模型
// （LIFO 池 + 单热连接假设、指数间隔），实测数据由 stats 包给出，两者对比。
//
// 核心推演：
//
//	空闲杀手阈值  K = min(上游 idle, 设备 idle)
//	网关安全窗口  T = min(网关 pool idle, 网关 pool max life)
//	一次"复用"撞车，当且仅当连接空闲时长 G > K 时它仍躺在池里，即 T > K
//	（或者 G 落在 (K, T) 区间）。
//	指数间隔 G~Exp(1/mean) 时：P(G > x) = exp(-x/mean)
package predict

import (
	"math"
	"time"

	"staleconnlab/internal/spec"
)

// Prediction 单个上游在一套网关配置下的推演结果（比例均为 0-1）。
type Prediction struct {
	Upstream string

	IdleKill       float64 // K，秒（真实世界量级）
	IdleKillSource string
	PoolIdle       float64 // T 中的空闲部分，秒
	PoolMaxLife    float64
	SafeWindow     float64 // T = min(poolIdle, poolMaxLife)，秒
	Vulnerable     bool    // T >= K：存在撞车窗口
	WindowWidth    float64 // max(0, T-K)，秒

	// 一次"复用"发生时连接已死的概率（按流量间隔分布加权）
	StalePerReuse float64
	// 拆解：空闲杀手 / 寿命杀手 各自贡献
	StaleFromIdle float64
	StaleFromLife float64

	// PreCheck 能挡住的部分（FIN 类：上游 FIN、设备 FIN、带 close 头的关闭）
	PreCheckBlocked float64
	// PreCheck 挡不住的部分：RST 竞态与黑洞（黑洞会以网关超时形式暴露）
	UndetectableRST   float64
	UndetectableBlack float64

	// 最终用户可见错误率推演（所有请求口径，含新建连接）
	PredUserErrorRate float64
	PredStaleRate     float64 // 其中归为 stale_conn_reuse 的部分
	PredTimeoutRate   float64 // 其中归为 gw_timeout 的部分（黑洞）
	// 幂等请求重试后残留错误率（一次重试仍撞车的二阶概率）
	PredResidualAfterRetry float64

	// 流量特征
	IdleGapMean   float64 // 平均请求间隔（秒，真实量级）
	Bursty        bool
	LongIdle      bool
	FlurriesPerSec float64
	ReuseRate     float64 // 推演的连接复用比例
}

type Input struct {
	Up    spec.UpstreamSpec
	MB    spec.MiddleboxSpec
	GW    spec.GatewaySpec
	Tr    spec.TrafficSpec
	Scale float64 // 时间缩放系数：推演在缩放后的时间轴上进行，与模拟器一致
}

// ReaperMaxInterval 网关连接池回收器扫描周期的上限（与 gateway/pool.go 一致，
// 自适应后实际 J = min(100ms, 最小池空闲/4)）。推演按最坏情况取上限估计。
const ReaperMaxInterval = 0.1 // 100ms

// sd 缩放后的时长（秒）
func (in Input) sd(d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return d.Seconds() * in.Scale
}

// Analyze 对单个上游做推演。
func Analyze(in Input) Prediction {
	p := Prediction{Upstream: in.Up.Name}

	// ---- 1. 链路上的空闲杀手（缩放后的模拟时间轴，单位秒） ----
	kill := in.sd(in.Up.IdleTimeout)
	src := "upstream:" + in.Up.Profile
	if in.MB.Mode != spec.MBNone && in.sd(in.MB.Idle) < kill {
		kill = in.sd(in.MB.Idle)
		src = "middlebox:" + string(in.MB.Mode)
	}
	p.IdleKill = kill
	p.IdleKillSource = src
	p.PoolIdle = in.sd(in.GW.PoolIdle)
	p.PoolMaxLife = in.sd(in.GW.PoolMaxLife)

	safe := p.PoolIdle
	if p.PoolMaxLife > 0 && (safe == 0 || p.PoolMaxLife < safe) {
		safe = p.PoolMaxLife
	}
	p.SafeWindow = safe
	// 回收器自适应扫描：实际粒度 J = min(上限 100ms, 最小池空闲/4)。
	// 连接在 [T, T+J] 之间的某次扫描被回收，只有 G > K 且 G <= T+J 的间隔
	// 才会形成"复用死连接"。
	jitter := ReaperMaxInterval
	if q := safe / 4; q < jitter {
		jitter = q
	}
	effectiveHold := safe + jitter
	if effectiveHold >= kill {
		p.Vulnerable = true
		p.WindowWidth = effectiveHold - kill
	}

	// ---- 2. 流量间隔分布（同样换算到缩放后的时间轴） ----
	mean := in.sd(in.Tr.MeanInterval)
	p.IdleGapMean = mean
	switch in.Tr.Kind {
	case spec.TrafficLongIdle:
		p.LongIdle = true
	case spec.TrafficBursty:
		p.Bursty = true
	}

	// 复用比例：池里有热连接时几乎总复用。稳态取 1-1/每个生命周期请求数，
	// 长空闲场景每个 flurry 的第一个请求也复用旧连接（LIFO 池里它还在）。
	p.ReuseRate = 0.95
	if in.Tr.Kind == spec.TrafficLongIdle {
		p.ReuseRate = 0.9 // flurry 内多个请求复用，首请求撞车
	}

	// ---- 3. P(空闲时长 > x) 的分布函数 ----
	probIdleBeyond := func(x float64) float64 {
		if x <= 0 {
			return 1
		}
		switch in.Tr.Kind {
		case spec.TrafficSteady:
			// 指数间隔
			return math.Exp(-x / mean)
		case spec.TrafficBursty:
			// 忙窗口内间隔极小（几乎不可能超时），闲窗口间隔 ~ BurstOff。
			// 用两个指数分布混合，权重为时间占比。
			on := in.sd(in.Tr.BurstOn)
			off := in.sd(in.Tr.BurstOff)
			gap := in.sd(in.Tr.BurstGap)
			fOff := off / (on + off)
			inOn := math.Exp(-x / math.Max(gap, 0.05))
			inOff := math.Exp(-x / off)
			return (1-fOff)*inOn + fOff*inOff
		case spec.TrafficLongIdle:
			// 每个 flurry 首请求前的空闲 = IdleGap（缩放后仍远超所有 K）
			gap := in.sd(in.Tr.IdleGap)
			if gap > x {
				return 1.0 / float64(in.Tr.FlurrySize) // 首请求占 flurry 的比例
			}
			return 0
		}
		return math.Exp(-x / mean)
	}

	// ---- 4. 撞车概率拆解 ----
	// 网关在 T+J（回收粒度）之前不会真正回收，所以"复用一条被空闲杀手弄死的
	// 连接"的概率是 P(K < G <= T+J)：间隔太长连接已被网关自己回收，不算撞车。
	if p.Vulnerable {
		p.StaleFromIdle = probIdleBeyond(kill) - probIdleBeyond(effectiveHold)
		if p.StaleFromIdle < 0 {
			p.StaleFromIdle = 0
		}
	}
	// 寿命杀手：若网关没有更短的寿命，连接可能活到上游 max life 被强杀
	if in.Up.MaxLife > 0 {
		upLife := in.sd(in.Up.MaxLife)
		if p.PoolMaxLife == 0 || p.PoolMaxLife > upLife {
			// 间隔分布对寿命问题不敏感：连接持续使用时寿命到期概率，近似
			// P(连接在两次请求之间跨过寿命点)，用忙时请求间隔估
			p.StaleFromLife = 0.15 * probIdleBeyond(upLife*0.9)
		}
	}
	p.StalePerReuse = p.StaleFromIdle + p.StaleFromLife
	if p.StalePerReuse > 1 {
		p.StalePerReuse = 1
	}

	// ---- 5. 按关闭信号类型拆可检测性 ----
	finLike := 0.0
	rstLike := 0.0
	blackLike := 0.0
	// 空闲杀手来源决定信号类型
	if src == "middlebox:"+string(spec.MBBlackhole) {
		blackLike = p.StaleFromIdle
	} else if src == "middlebox:"+string(spec.MBRst) {
		rstLike = p.StaleFromIdle
	} else if src == "middlebox:"+string(spec.MBFin) {
		finLike = p.StaleFromIdle
	} else {
		// 杀手是上游
		if in.Up.CloseStyle == spec.CloseRST && !in.Up.SendClose {
			rstLike = p.StaleFromIdle
		} else {
			finLike = p.StaleFromIdle
		}
	}
	// 寿命杀手的信号也跟随上游关闭风格
	lifeFin, lifeRst := 0.0, 0.0
	if p.StaleFromLife > 0 {
		if in.Up.CloseStyle == spec.CloseRST && !in.Up.SendClose {
			lifeRst = p.StaleFromLife
		} else {
			lifeFin = p.StaleFromLife
		}
	}
	finLike += lifeFin
	rstLike += lifeRst

	if in.GW.PreCheck {
		// 非阻塞探测能稳定捕获已入栈的 FIN/RST；RST 与写请求存在竞态，
		// 极小概率探测通过后写才报错，按 10% 残留建模
		p.PreCheckBlocked = finLike + 0.9*rstLike
		p.UndetectableRST = 0.1 * rstLike
	} else {
		p.UndetectableRST = rstLike
	}
	// 黑洞任何探测都无效；keepalive 且间隔短于设备空闲时可保持流表
	if in.GW.KeepAlive && in.GW.KeepAliveIdle > 0 &&
		in.sd(in.GW.KeepAliveIdle)*3 <= (func() float64 {
			if in.MB.Mode != spec.MBNone {
				return in.sd(in.MB.Idle)
			}
			return math.MaxFloat64
		})() {
		p.UndetectableBlack = blackLike * 0.02 // 98% 被保活消除，留 2% 启动竞态余量
	} else {
		p.UndetectableBlack = blackLike
	}

	// ---- 6. 用户可见错误率 ----
	// 复用率加权；PreCheck 挡下的部分换一条新连接重试，不产生用户错误
	var staleVisible, blackVisible float64
	if in.GW.PreCheck {
		// FIN 全挡；RST 因探测与写请求之间的竞态留 10% 残留
		staleVisible = 0.1 * rstLike
	} else {
		// 无探测：FIN 与 RST 都会在下一次读写时暴露成 stale_conn_reuse
		staleVisible = finLike + rstLike
	}
	blackVisible = p.UndetectableBlack

	// ---- 6b. PreCheck 竞态下限（即使撞车窗口已被网关短超时消除也存在） ----
	// 物理事实：非阻塞探测只能证明"探测那一刻"连接还活着，无法证明随后的
	// 写请求期间它仍活着。若复用时刻距杀手超时 K 的余量小于
	// 探测-写-网络到达这段竞态窗口 R（本模拟回环约 1-3ms，真实网络更大），
	// 对端可能在探测通过后、请求到达前关闭。R/K 即每次复用的竞态概率，
	// 再按"复用发生在 K 附近"的间隔密度加权。这里用解析上界保守估计。
	if in.GW.PreCheck && p.WindowWidth <= 0 {
		const raceWindowSec = 0.003 // 3ms，回环实测的探测到请求到达量级
		// 连接在池里最老能活到 T（=0.5K 或 0.7K），距 K 的余量为 K-T；
		// 只有间隔分布把连接推到 [K-R, K] 附近才有竞态，概率为该小区间的密度
		near := probIdleBeyond(math.Max(0, kill-raceWindowSec)) - probIdleBeyond(kill)
		if near > 0 {
			// 仅当网关余量不足以容纳竞态窗口时才计入（余量充足时为 0）
			margin := kill - p.SafeWindow
			if margin < raceWindowSec*2 {
				staleVisible += near
			}
		}
	}

	p.PredStaleRate = p.ReuseRate * staleVisible
	p.PredTimeoutRate = p.ReuseRate * blackVisible
	p.PredUserErrorRate = p.PredStaleRate + p.PredTimeoutRate

	// 幂等重试：同类错误二阶概率近似为当前每复用撞车率（两次尝试独立近似）
	if in.GW.RetryIdem {
		q := p.PredUserErrorRate
		p.PredResidualAfterRetry = q * q
	} else {
		p.PredResidualAfterRetry = p.PredUserErrorRate
	}
	return p
}
