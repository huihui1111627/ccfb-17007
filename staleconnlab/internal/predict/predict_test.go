package predict

import (
	"math"
	"testing"
	"time"

	"staleconnlab/internal/spec"
)

func baseInput(scale float64) Input {
	return Input{
		Up: spec.UpstreamSpec{
			Name:        "svc-test",
			IdleTimeout: 60 * time.Second,
			CloseStyle:  spec.CloseFIN,
			SendClose:   true,
		},
		MB: spec.MiddleboxSpec{Mode: spec.MBNone},
		GW: spec.GatewaySpec{
			PoolIdle:  90 * time.Second,
			PreCheck:  false,
			RetryIdem: true,
			MaxConns:  16,
		},
		Tr: spec.TrafficSpec{
			Kind:         spec.TrafficSteady,
			MeanInterval: 30 * time.Second,
		},
		Scale: scale,
	}
}

// 朴素配置（网关空闲 90s > 上游 60s）必须判为易受攻击且推演错误率显著大于 0。
func TestAnalyze_NaiveConfigVulnerable(t *testing.T) {
	p := Analyze(baseInput(0.02))
	if !p.Vulnerable {
		t.Fatalf("朴素配置应当 vulnerable，got window=%v", p.WindowWidth)
	}
	if p.PredUserErrorRate <= 0 {
		t.Fatalf("应当推演得出正的用户错误率，got %v", p.PredUserErrorRate)
	}
	// 指数间隔缩后 mean=0.6s，K=1.2s；回收器把连接持有到 T+jitter=1.8+0.1s，
	// 撞车概率 = P(K<G<=T+J) = exp(-K/mean) - exp(-(T+J)/mean)
	hold := 1.8 + ReaperMaxInterval
	want := (math.Exp(-1.2/0.6) - math.Exp(-hold/0.6)) * p.ReuseRate
	if math.Abs(p.PredStaleRate-want) > 0.02 {
		t.Fatalf("stale 率推演偏离解析区间值：got %.4f want %.4f", p.PredStaleRate, want)
	}
}

// 建议配置（网关空闲远短于上游）必须判为安全，窗口关闭。
func TestAnalyze_RecommendedConfigSafe(t *testing.T) {
	in := baseInput(0.02)
	in.GW.PoolIdle = 30 * time.Second // 0.6s 缩后 < 1.2s 杀手
	in.GW.PreCheck = true
	p := Analyze(in)
	if p.Vulnerable {
		t.Fatalf("建议配置不应 vulnerable，window=%v", p.WindowWidth)
	}
	// 无竞态下限触发条件时（余量 0.6s 远大于 3ms 窗口），错误率应为 0
	if p.PredUserErrorRate != 0 {
		t.Fatalf("余量充足时推演错误率应为 0，got %v", p.PredUserErrorRate)
	}
}

// 黑洞设备：无 keepalive 时错误以超时形式暴露；开 keepalive 后应基本消除。
func TestAnalyze_BlackholeKeepAlive(t *testing.T) {
	in := baseInput(0.02)
	in.MB = spec.MiddleboxSpec{Mode: spec.MBBlackhole, Idle: 45 * time.Second}
	in.Up.IdleTimeout = 90 * time.Second // 让设备成为最短杀手（0.9s 缩后）
	in.GW.PoolIdle = 90 * time.Second
	p := Analyze(in)
	if p.PredTimeoutRate <= 0 {
		t.Fatalf("黑洞无保活应推演得出超时率，got %v", p.PredTimeoutRate)
	}
	// 开 keepalive 且探测间隔短于设备阈值
	in.GW.KeepAlive = true
	in.GW.KeepAliveIdle = 15 * time.Second // 设备 45s 的 1/3
	in.GW.KeepAliveInt = 7 * time.Second
	p2 := Analyze(in)
	if p2.PredTimeoutRate >= p.PredTimeoutRate {
		t.Fatalf("keepalive 应大幅降低黑洞超时率：before %.4f after %.4f", p.PredTimeoutRate, p2.PredTimeoutRate)
	}
}

// 杀手来源识别：设备比上游短时应归因到 middlebox。
func TestAnalyze_KillerSource(t *testing.T) {
	in := baseInput(0.02)
	in.MB = spec.MiddleboxSpec{Mode: spec.MBRst, Idle: 30 * time.Second} // 短于上游 60s
	p := Analyze(in)
	if p.IdleKillSource != "middlebox:"+string(spec.MBRst) {
		t.Fatalf("杀手应是中间设备，got %s", p.IdleKillSource)
	}
	if math.Abs(p.IdleKill-0.6) > 1e-9 { // 30s * 0.02
		t.Fatalf("杀手阈值缩放错误：got %v want 0.6", p.IdleKill)
	}
}

// PreCheck 对 FIN 类应当能完全挡住用户可见错误。
func TestAnalyze_PreCheckBlocksFIN(t *testing.T) {
	in := baseInput(0.02)
	in.GW.PreCheck = true
	// FIN 风格上游
	p := Analyze(in)
	// vulnerable 仍为真（窗口存在），但用户可见 stale 应只剩竞态下限
	if p.PreCheckBlocked <= 0 {
		t.Fatalf("FIN 类应计入 PreCheck 可拦截量，got %v", p.PreCheckBlocked)
	}
}
