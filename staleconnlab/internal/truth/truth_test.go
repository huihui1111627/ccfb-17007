package truth

import (
	"testing"

	"staleconnlab/internal/events"
)

// 构造一组带连接 ID 贯穿的事件，验证撞车裁决：
// 上游先空闲关闭连接，网关随后复用该连接报 EOF。
func TestBuild_StaleReuseVerdict(t *testing.T) {
	conn := "gw-c1"
	req := "req-1"
	evs := []events.Event{
		{Phase: "A", Kind: events.EvUpAccept, Upstream: "svc", ConnID: conn},
		{Phase: "A", Kind: events.EvUpIdleClose, Upstream: "svc", ConnID: conn,
			CloseReason: "idle_timeout", CloseStyle: "fin"},
		{Phase: "A", Kind: events.EvGWPoolGet, Upstream: "svc", ConnID: conn,
			Reused: true, ConnIdleMS: 1500},
		{Phase: "A", Kind: events.EvGWResult, Upstream: "svc", ConnID: conn,
			RequestID: req, Attempt: 1, ErrClass: "stale_conn_reuse", ErrText: "EOF"},
	}
	vs := Build(evs)
	if len(vs) != 1 {
		t.Fatalf("应裁决 1 个结果，got %d", len(vs))
	}
	v := vs[0]
	if v.Truth != Stale {
		t.Fatalf("真值应为 %s，got %s，证据 %v", Stale, v.Truth, v.Evidence)
	}
	if !v.Match {
		t.Fatalf("网关 stale_conn_reuse 与真值应相容")
	}
	if v.Delivered {
		t.Fatalf("撞车请求上游不应有 up_request，Delivered 必须为 false")
	}
	if v.IdleMSAtErr != 1500 {
		t.Fatalf("空闲时长透传错误：got %d", v.IdleMSAtErr)
	}
}

// 黑洞设备掐流后网关超时，应裁决为 blackhole 而不是普通超时。
func TestBuild_BlackholeTimeout(t *testing.T) {
	conn := "gw-c2"
	evs := []events.Event{
		{Phase: "A", Kind: events.EvMBIdleDrop, Upstream: "svc", ConnID: conn,
			CloseStyle: "blackhole", CloseReason: "mb_idle"},
		{Phase: "A", Kind: events.EvGWResult, Upstream: "svc", ConnID: conn,
			RequestID: "r2", Attempt: 1, ErrClass: "gw_timeout"},
	}
	vs := Build(evs)
	if vs[0].Truth != Blackhole {
		t.Fatalf("应裁决 blackhole，got %s", vs[0].Truth)
	}
	if !vs[0].Match {
		t.Fatalf("黑洞在网关侧表现为超时，分类应判相容")
	}
}

// 上游真实慢处理导致的网关超时，应与黑洞区分开。
func TestBuild_UpstreamSlowDistinguished(t *testing.T) {
	evs := []events.Event{
		{Phase: "A", Kind: events.EvUpFault, Upstream: "svc", RequestID: "r3",
			CloseReason: "injected_slow"},
		{Phase: "A", Kind: events.EvUpRequest, Upstream: "svc", RequestID: "r3", ConnID: "gw-c3"},
		{Phase: "A", Kind: events.EvGWResult, Upstream: "svc", ConnID: "gw-c3",
			RequestID: "r3", Attempt: 1, ErrClass: "gw_timeout"},
	}
	vs := Build(evs)
	if vs[0].Truth != UpstreamSlow {
		t.Fatalf("应裁决 upstream_slow，got %s", vs[0].Truth)
	}
	if !vs[0].Delivered {
		t.Fatalf("慢处理请求上游确实收到了，Delivered 必须为 true")
	}
}

// 上游真实 5xx 必须归到 upstream_5xx，不能误判成连接问题。
func TestBuild_Real5xx(t *testing.T) {
	evs := []events.Event{
		{Phase: "A", Kind: events.EvUpFault, Upstream: "svc", RequestID: "r4",
			CloseReason: "injected_500", StatusCode: 500},
		{Phase: "A", Kind: events.EvGWResult, Upstream: "svc", RequestID: "r4",
			ConnID: "gw-c4", Attempt: 1, ErrClass: "upstream_5xx", StatusCode: 500},
	}
	vs := Build(evs)
	if vs[0].Truth != Upstream5xx || !vs[0].Match {
		t.Fatalf("5xx 裁决错误：truth=%s match=%v", vs[0].Truth, vs[0].Match)
	}
}

// POST 重试安全：非幂等请求即使撞车未送达，也不应被自动重试。
func TestPOSTStats_NeverRetriesPOST(t *testing.T) {
	vs := []Verdict{
		{Method: "POST", RequestID: "p1", Truth: Stale, Delivered: false, GWClass: "stale_conn_reuse"},
		{Method: "POST", RequestID: "p2", Truth: OK, Delivered: true, GWClass: ""},
		{Method: "GET", RequestID: "g1", Truth: Stale, Attempt: 2, GWClass: "stale_conn_reuse"},
	}
	s := POSTStats(vs)
	if s.TotalPOST != 2 || s.DeliveredPOST != 1 {
		t.Fatalf("POST 统计错误：%+v", s)
	}
	if s.RetriedPOST != 0 {
		t.Fatalf("POST 永远不应被自动重试，got %d", s.RetriedPOST)
	}
	if s.StaleUndelivered != 1 {
		t.Fatalf("应有 1 个撞车未送达 POST，got %d", s.StaleUndelivered)
	}
}
