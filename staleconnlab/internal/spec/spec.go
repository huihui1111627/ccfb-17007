// Package spec 定义实验中所有组件的配置：上游、中间设备、网关、流量。
//
// 为了在几十秒内跑完实验，所有超时都通过 RunConfig.Scale 等比缩小
// （例如 Scale=0.02 时 75s 的真实空闲超时变成 1.5s）。配置里的名字
// （75s、90s 等）仍然按真实世界的量级展示，推演公式用的也是这些值。
package spec

import (
	"math/rand"
	"time"
)

// CloseStyle 上游/中间设备关闭空闲连接的方式。
type CloseStyle string

const (
	CloseFIN CloseStyle = "fin" // 优雅关闭，对端下一次读得到 EOF
	CloseRST CloseStyle = "rst" // 直接发 RST（SO_LINGER=0），对端下一次读写得到 connection reset
)

// MBDropMode 中间设备掐空闲连接的模式。
type MBDropMode string

const (
	MBNone     MBDropMode = "none"     // 不掐
	MBFin      MBDropMode = "fin"      // 优雅 FIN（容易被网关检测到）
	MBRst      MBDropMode = "rst"      // 直接 RST（模拟部分四层 LB / NAT 设备）
	MBBlackhole MBDropMode = "blackhole" // 黑洞：两端都不通知，直接丢后续包（最难排查的那种）
)

// TrafficKind 流量形态。
type TrafficKind string

const (
	TrafficSteady   TrafficKind = "steady"   // 泊松到达，均值间隔 MeanInterval
	TrafficBursty   TrafficKind = "bursty"   // 忙一阵闲一阵：开 BurstOn 秒、关 BurstOff 秒
	TrafficLongIdle TrafficKind = "longidle" // 长时间没请求，突然来一个
)

// UpstreamSpec 单个上游服务的固定画像（两个实验阶段之间不变）。
type UpstreamSpec struct {
	Name        string        // 服务名，如 svc-01-java
	Profile     string        // 语言/框架画像名
	Addr        string        // 运行时填充：监听地址
	IdleTimeout time.Duration // 上游服务端空闲超时
	MaxLife     time.Duration // 连接最长存活时间，0 表示不限
	MaxRequests int           // 单连接最多处理多少个请求，0 表示不限
	CloseStyle  CloseStyle    // 空闲/寿命到期时怎么关
	SendClose   bool          // 关闭前是否在最后一个响应里带 Connection: close
	Inject500   float64       // 每个请求随机返回 500 的概率
	SlowChance  float64       // 每个请求随机慢处理的概率（验证网关超时与真实故障的区分）
	SlowDelay   time.Duration // 慢处理延迟
}

// MiddleboxSpec 中间设备配置。Idle=0/Mode=none 表示没有设备（网关直连上游）。
type MiddleboxSpec struct {
	Upstream   string
	Mode       MBDropMode
	Idle       time.Duration // 每流空闲多久后掐
	ListenAddr string        // 运行时填充
}

// TrafficSpec 发给某个上游的流量。
type TrafficSpec struct {
	Upstream     string
	Kind         TrafficKind
	MeanInterval time.Duration // steady 下的平均请求间隔（指数分布）
	BurstOn      time.Duration // bursty：忙窗口长度
	BurstOff     time.Duration // bursty：闲窗口长度
	BurstGap     time.Duration // 忙窗口内请求间隔（固定）
	IdleGap      time.Duration // longidle：两次流量之间的空窗
	FlurrySize   int           // longidle：空窗后连续打多少个请求
	PostRatio    float64       // POST（非幂等）占比
}

// GatewaySpec 网关针对单个上游的连接池配置（每个阶段可以不同）。
type GatewaySpec struct {
	Upstream      string
	PoolIdle      time.Duration // 网关侧连接空闲超时
	PoolMaxLife   time.Duration // 网关侧连接最长寿命，0 不限
	PreCheck      bool          // 复用前做一次非阻塞读探测
	KeepAlive     bool          // 是否开启 TCP keepalive
	KeepAliveIdle time.Duration // keepalive 空闲多久后开始探测
	KeepAliveInt  time.Duration // 探测间隔
	DialTimeout   time.Duration
	ReqTimeout    time.Duration // 单次请求超时
	MaxConns      int           // 每上游最大连接数
	RetryIdem     bool          // 幂等请求遇到连接类错误是否自动重试
}

// RunConfig 一次实验运行的全局参数。
type RunConfig struct {
	Scale        float64       // 时间缩放系数，真实超时 * Scale = 模拟超时
	PhaseA       time.Duration // 朴素配置阶段时长（模拟时间）
	PhaseB       time.Duration // 建议配置阶段时长
	ResultTopN   int
}

// DefaultRunConfig 默认运行参数：Scale=0.02，约 75s 量级的超时缩到 1.5s，
// 每阶段 45s 模拟时间，真实墙钟约 90s+。
func DefaultRunConfig() RunConfig {
	return RunConfig{
		Scale:      0.02,
		PhaseA:     45 * time.Second,
		PhaseB:     45 * time.Second,
		ResultTopN: 10,
	}
}

// Scaled 把真实世界超时按缩放系数换算成模拟时间。
func (c RunConfig) Scaled(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(float64(d) * c.Scale)
}

// profileDefaults 几种典型语言/框架的默认 keep-alive 超时画像（取常见默认值，
// 具体版本会有差异，这里用于模拟"各自默认超时都不一样"的局面）。
type profileDef struct {
	name        string
	idle        time.Duration
	maxLife     time.Duration
	maxRequests int
	close       CloseStyle
	sendClose   bool
	note        string
}

var profileDefs = []profileDef{
	// Java 系常见做法：空闲超时后优雅关闭，最后一个响应带 Connection: close
	{"java-tomcat", 75 * time.Second, 0, 100, CloseFIN, true, "Tomcat keepAliveTimeout 默认 60-75s"},
	// Go net/http 服务器：默认无空闲超时（这里给一个运维常配的值），FIN 关闭
	{"go-http", 90 * time.Second, 0, 0, CloseFIN, false, "Go server 默认无 idle timeout，常被运维改成 60-120s"},
	// Node.js http.Server：headersTimeout/keepAliveTimeout 5s 起，socket 销毁多为 RST 风格
	{"nodejs", 30 * time.Second, 0, 0, CloseRST, true, "Node keepAliveTimeout 常见 5-30s，server.close 直接 destroy"},
	// Python gunicorn sync worker：keepalive 默认仅 2s，FIN
	{"python-gunicorn", 5 * time.Second, 0, 0, CloseFIN, true, "gunicorn --keepalive 默认 2s，极短"},
	// Nginx 反代到上游：keepalive_requests 1000、keepalive_timeout 60s
	{"nginx-upstream", 60 * time.Second, 0, 1000, CloseFIN, true, "nginx keepalive_timeout 60s / keepalive_requests 1000"},
	// C++ 自研服务：RST 回收，不发 close 头，且有连接寿命上限
	{"cpp-legacy", 45 * time.Second, 10 * time.Minute, 0, CloseRST, false, "自研框架直接 RST 回收，无 close 信号"},
}

// BuildTopology 生成 36 个上游的确定性拓扑：6 种画像 x 6 组，
// 中间设备模式和流量形态按固定规则组合，保证可复现。
func BuildTopology(rng *rand.Rand) ([]UpstreamSpec, []MiddleboxSpec, []TrafficSpec) {
	const n = 36
	ups := make([]UpstreamSpec, 0, n)
	mbs := make([]MiddleboxSpec, 0, n)
	trs := make([]TrafficSpec, 0, n)

	for i := 0; i < n; i++ {
		p := profileDefs[i%len(profileDefs)]
		name := fname(i, p.name)

		up := UpstreamSpec{
			Name:        name,
			Profile:     p.name,
			IdleTimeout: p.idle,
			MaxLife:     p.maxLife,
			MaxRequests: p.maxRequests,
			CloseStyle:  p.close,
			SendClose:   p.sendClose,
		}
		// 个别上游注入真实故障，用来检验归因能不能区分"撞车"和"上游真挂"
		if i%11 == 7 {
			up.Inject500 = 0.01
		}
		if i%13 == 5 {
			up.SlowChance = 0.05
			// 真实 90s 慢处理，缩放后 1.8s，超过网关 ReqTimeout(60s→1.2s)，
			// 用来检验"上游真慢导致网关超时"与"黑洞导致网关超时"能否区分
			up.SlowDelay = 90 * time.Second
		}
		ups = append(ups, up)

		// 中间设备：一半左右的上游前面隔着会掐连接的设备
		var mode MBDropMode
		switch i % 5 {
		case 0:
			mode = MBNone
		case 1:
			mode = MBFin
		case 2:
			mode = MBRst
		case 3:
			mode = MBBlackhole
		default:
			// 部分节点无设备，保证每种画像都有直连对照组
			mode = MBNone
		}
		mb := MiddleboxSpec{
			Upstream: name,
			Mode:     mode,
		}
		if mode != MBNone {
			// 设备空闲阈值 40-70s 不等，和上游超时相互独立
			mb.Idle = time.Duration(40+rng.Intn(31)) * time.Second
		}
		mbs = append(mbs, mb)

		// 流量：三种形态轮转，间隔围绕各超时量级取，制造不同撞车概率
		var t TrafficSpec
		t.Upstream = name
		t.PostRatio = 0.15 + rng.Float64()*0.2
		base := []time.Duration{2 * time.Second, 10 * time.Second, 35 * time.Second, 80 * time.Second, 150 * time.Second}
		mean := base[i%len(base)] + time.Duration(rng.Intn(5))*time.Second
		switch i % 3 {
		case 0:
			t.Kind = TrafficSteady
			t.MeanInterval = mean
		case 1:
			t.Kind = TrafficBursty
			t.MeanInterval = mean
			t.BurstOn = time.Duration(20+rng.Intn(40)) * time.Second
			t.BurstOff = time.Duration(60+rng.Intn(120)) * time.Second
			t.BurstGap = time.Duration(1+rng.Intn(3)) * time.Second
		default:
			t.Kind = TrafficLongIdle
			t.IdleGap = time.Duration(2+rng.Intn(4)) * time.Minute // 真实时间 2-5 分钟，缩后 2.4-6s
			t.FlurrySize = 2 + rng.Intn(4)
			t.MeanInterval = 200 * time.Millisecond
		}
		trs = append(trs, t)
	}
	return ups, mbs, trs
}

func fname(i int, profile string) string {
	return fnum("svc", i+1) + "-" + profile
}

func fnum(prefix string, i int) string {
	// 01, 02, ... 36，排序友好
	if i < 10 {
		return prefix + "-0" + itoa(i)
	}
	return prefix + "-" + itoa(i)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(b[pos:])
}

// NaiveGatewaySpecs 阶段 A：所有上游一套朴素配置。
// 网关空闲超时 90s、无寿命上限、不做复用探测、不开 keepalive ——
// 典型的"默认配置一把梭"，必然比一部分上游/设备的超时更长。
func NaiveGatewaySpecs(ups []UpstreamSpec) []GatewaySpec {
	out := make([]GatewaySpec, len(ups))
	for i, u := range ups {
		out[i] = GatewaySpec{
			Upstream:    u.Name,
			PoolIdle:    90 * time.Second,
			PoolMaxLife: 0,
			PreCheck:    false,
			KeepAlive:   false,
			DialTimeout: 5 * time.Second,
			ReqTimeout:  60 * time.Second,
			MaxConns:    16,
			RetryIdem:   true,
		}
	}
	return out
}

// Recommendation 是针对单个上游的配置建议与理由。
type Recommendation struct {
	Spec       GatewaySpec
	Reasons    []string
	IdleKiller string // 链路上最短的空闲超时来源描述
	IdleKill   time.Duration
}

// Recommend 依据上游自身超时和中间设备超时给出建议配置。
// 核心原则：网关空闲超时必须显著短于链路上最短的空闲超时；
// 设备黑洞/RST 无法靠客户端探测完全兜底时，再叠加 keepalive。
func Recommend(u UpstreamSpec, mb MiddleboxSpec) Recommendation {
	kill := u.IdleTimeout
	killer := "upstream(" + u.Profile + ")"
	if mb.Mode != MBNone && mb.Idle < kill {
		kill = mb.Idle
		killer = "middlebox(" + string(mb.Mode) + ")"
	}
	// 留 50% 余量而不是常见的 70%：回收器按固定周期扫描（本模拟 100ms，
	// 真实网关通常 1-5s），加上 PreCheck 与对端关闭之间的竞态窗口，
	// 网关超时必须保证 T + 扫描周期 + 竞态窗口 < K。对 gunicorn 这类 2-5s
	// 级别的超短上游，70% 余量（T=0.7K）叠加抖动就会越界，50% 才稳。
	poolIdle := time.Duration(float64(kill) * 0.5)

	r := Recommendation{IdleKiller: killer, IdleKill: kill}
	r.Spec = GatewaySpec{
		Upstream:    u.Name,
		PoolIdle:    poolIdle,
		DialTimeout: 5 * time.Second,
		ReqTimeout:  60 * time.Second,
		MaxConns:    16,
		RetryIdem:   true,
	}
	r.Reasons = append(r.Reasons, "链路上最短空闲超时为 "+kill.String()+"（"+killer+"），网关空闲超时取其 50% = "+poolIdle.String())

	// 上游有连接寿命/请求数上限时，网关侧寿命取上游的 80%，把回收主动权拿到自己手里
	if u.MaxLife > 0 {
		r.Spec.PoolMaxLife = time.Duration(float64(u.MaxLife) * 0.8)
		r.Reasons = append(r.Reasons, "上游有最长寿命 "+u.MaxLife.String()+"，网关寿命取 80% = "+r.Spec.PoolMaxLife.String())
	}
	if u.MaxRequests > 0 {
		// 请求数上限换算寿命不好估，这里至少给一个保守寿命兜底
		if r.Spec.PoolMaxLife == 0 || r.Spec.PoolMaxLife > 5*time.Minute {
			r.Spec.PoolMaxLife = 5 * time.Minute
			r.Reasons = append(r.Reasons, "上游有单连接请求数上限 "+itoa(u.MaxRequests)+"，加 5m 保守寿命，避免临界回收撞车")
		}
	}

	// 设备会静默掐连接（RST/黑洞）时，FIN 信号指望不上：
	// 复用前非阻塞探测能抓住 FIN；黑洞只能靠 keepalive 让 NAT/设备保持流表
	switch mb.Mode {
	case MBFin:
		r.Spec.PreCheck = true
		r.Reasons = append(r.Reasons, "设备 FIN 关闭可被复用前非阻塞读探测捕获，开启 PreCheck 作双保险")
	case MBRst:
		r.Spec.PreCheck = true
		r.Reasons = append(r.Reasons, "设备 RST 关闭，PreCheck 可捕获已收到的 RST；网关空闲超时已短于设备，正常不会撞上")
	case MBBlackhole:
		r.Spec.PreCheck = true
		r.Spec.KeepAlive = true
		// keepalive 探测必须远短于设备空闲阈值，取 1/3
		ka := mb.Idle / 3
		r.Spec.KeepAliveIdle = ka
		r.Spec.KeepAliveInt = ka / 2
		r.Reasons = append(r.Reasons, "设备为黑洞模式，任何客户端探测都发现不了死连接，开启 TCP keepalive（"+ka.String()+
			" 起探）保持 NAT/流表存活，且网关空闲超时仍短于设备")
	case MBNone:
		// 直连且上游会发 Connection: close/FIN 时，PreCheck 便宜且有效；
		// RST 风格的上游主要靠"网关空闲更短"规避，PreCheck 兜底
		r.Spec.PreCheck = true
		r.Reasons = append(r.Reasons, "直连场景：PreCheck 非阻塞读成本极低，作为 FIN/RST 兜底")
	}
	if u.CloseStyle == CloseRST && mb.Mode == MBNone {
		r.Reasons = append(r.Reasons, "上游以 RST 回收连接且无 close 头，主要依赖网关空闲超时短于上游 "+u.IdleTimeout.String())
	}
	return r
}
