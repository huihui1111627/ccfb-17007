package gateway

import (
	"io"
	"net"
	"testing"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/spec"
)

// 起一个最小的 HTTP/1.1 回显上游，返回固定 200 和 keep-alive。
func startEchoUpstream(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 4096)
				for {
					c.SetReadDeadline(time.Now().Add(30 * time.Second))
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					if n == 0 {
						return
					}
					body := "ok"
					c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\n" + body))
				}
			}(c)
		}
	}()
	return ln.Addr().String()
}

func newTestClient(t *testing.T, g spec.GatewaySpec, addr string) *Client {
	store := events.NewStore(1000)
	c := NewClient(store, 1.0) // scale=1，不压缩时间
	c.Configure(g, addr)
	t.Cleanup(c.Stop)
	return c
}

// 连接复用：连续两个请求应复用同一条连接（reused 第二次为 true）。
func TestPool_ReusesConnection(t *testing.T) {
	addr := startEchoUpstream(t)
	c := newTestClient(t, spec.GatewaySpec{
		Upstream: "svc", PoolIdle: 5 * time.Second, DialTimeout: time.Second,
		ReqTimeout: time.Second, MaxConns: 4, RetryIdem: true,
	}, addr)
	r1 := c.Do(Request{Upstream: "svc", RequestID: "r1", Method: "GET", Path: "/"})
	r2 := c.Do(Request{Upstream: "svc", RequestID: "r2", Method: "GET", Path: "/"})
	if r1.ErrClass != "" || r2.ErrClass != "" {
		t.Fatalf("两个请求都应成功：%+v %+v", r1, r2)
	}
	gets := c.store.Query(events.Filter{Kind: events.EvGWPoolGet})
	if len(gets) != 1 || !gets[0].Reused {
		t.Fatalf("第二个请求应复用连接，pool_get 事件 %+v", gets)
	}
}

// 空闲回收：池空闲超时后，连接应被回收器关闭，下一个请求走新连接。
func TestPool_IdleReaperClosesConn(t *testing.T) {
	addr := startEchoUpstream(t)
	c := newTestClient(t, spec.GatewaySpec{
		Upstream: "svc", PoolIdle: 150 * time.Millisecond, DialTimeout: time.Second,
		ReqTimeout: time.Second, MaxConns: 4,
	}, addr)
	if r := c.Do(Request{Upstream: "svc", RequestID: "r1", Method: "GET"}); r.ErrClass != "" {
		t.Fatal(r.ErrText)
	}
	// 等回收器跑过两个周期
	time.Sleep(500 * time.Millisecond)
	closes := c.store.Query(events.Filter{Kind: events.EvGWConnClose})
	foundIdle := false
	for _, e := range closes {
		if e.CloseReason == "pool_idle_timeout" {
			foundIdle = true
		}
	}
	if !foundIdle {
		t.Fatalf("应出现 pool_idle_timeout 关闭事件，实际 %+v", closes)
	}
}

// 寿命回收：到达 MaxLife 的连接不应回到池里。
func TestPool_MaxLifeNotReturned(t *testing.T) {
	addr := startEchoUpstream(t)
	c := newTestClient(t, spec.GatewaySpec{
		Upstream: "svc", PoolIdle: time.Hour, PoolMaxLife: 100 * time.Millisecond,
		DialTimeout: time.Second, ReqTimeout: time.Second, MaxConns: 4,
	}, addr)
	if r := c.Do(Request{Upstream: "svc", RequestID: "r1", Method: "GET"}); r.ErrClass != "" {
		t.Fatal(r.ErrText)
	}
	time.Sleep(250 * time.Millisecond)
	if r := c.Do(Request{Upstream: "svc", RequestID: "r2", Method: "GET"}); r.ErrClass != "" {
		t.Fatal(r.ErrText)
	}
	// 两条连接（第二次拨号），且有寿命关闭
	dials := c.store.Query(events.Filter{Kind: events.EvGWDial})
	if len(dials) < 2 {
		t.Fatalf("寿命到期后应新建连接，拨号事件数 %d", len(dials))
	}
}

// PreCheck：对端已 FIN 的连接在复用时应被探测发现并换连，请求仍成功。
func TestPool_PreCheckDetectsClosedPeer(t *testing.T) {
	// 上游接受连接，处理一个请求后 FIN；同时持续 accept 新连接供换连
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 4096)
				if _, err := c.Read(buf); err != nil {
					return
				}
				c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok"))
				time.Sleep(50 * time.Millisecond)
				c.Close() // 模拟上游空闲关闭（FIN），每条连接只服务一个请求
			}(c)
		}
	}()
	store := events.NewStore(1000)
	c := NewClient(store, 1.0)
	c.Configure(spec.GatewaySpec{
		Upstream: "svc", PoolIdle: 10 * time.Second, PreCheck: true,
		DialTimeout: time.Second, ReqTimeout: 2 * time.Second, MaxConns: 4,
	}, ln.Addr().String())
	t.Cleanup(c.Stop)

	if r := c.Do(Request{Upstream: "svc", RequestID: "r1", Method: "GET"}); r.ErrClass != "" {
		t.Fatal(r.ErrText)
	}
	time.Sleep(150 * time.Millisecond) // 等上游 FIN 到达并被内核标记
	// 第二个请求：PreCheck 发现死连接 -> 关闭它 -> 拨号新连接 -> 成功
	r2 := c.Do(Request{Upstream: "svc", RequestID: "r2", Method: "GET"})
	if r2.ErrClass != "" {
		t.Fatalf("PreCheck 换连后请求应成功：%+v", r2)
	}
	pre := store.Query(events.Filter{Kind: events.EvGWPreCheck})
	if len(pre) == 0 {
		t.Fatalf("第二次复用应产生 PreCheck 事件")
	}
	bad := false
	for _, e := range pre {
		if !e.PreCheckOK {
			bad = true
		}
	}
	if !bad {
		t.Fatalf("对端 FIN 后 PreCheck 应至少失败一次，事件 %+v", pre)
	}
	// 失败的 PreCheck 应紧随一条 precheck_failed 关闭
	closes := store.Query(events.Filter{Kind: events.EvGWConnClose})
	hasPreFail := false
	for _, e := range closes {
		if e.CloseReason == "precheck_failed" {
			hasPreFail = true
		}
	}
	if !hasPreFail {
		t.Fatalf("应有 precheck_failed 连接关闭事件，实际 %+v", closes)
	}
}

// 错误分类：写已关闭连接应归类为 stale_conn_reuse，而不是模糊的其它错误。
func TestClassifyConnError(t *testing.T) {
	if got := classifyConnError(io.EOF, true); got != ErrStaleReuse {
		t.Fatalf("写阶段 EOF 应判 stale，got %s", got)
	}
	if got := classifyConnError(io.EOF, false); got != ErrProtocol {
		t.Fatalf("未写请求的 EOF 应判 protocol，got %s", got)
	}
	if got := classifyConnError(net.ErrClosed, true); got != ErrOtherIO {
		// ErrClosed 不含 reset/EOF 关键词，落 other_io
		t.Fatalf("got %s", got)
	}
}
