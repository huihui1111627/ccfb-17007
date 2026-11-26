package middlebox

import (
	"net"
	"sync"
	"testing"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/spec"
)

// 起一个只读取不响应的 dummy 上游，并在测试结束时关闭监听和所有连接。
func startSilentUpstream(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			go func(c net.Conn) {
				buf := make([]byte, 1024)
				for {
					if _, err := c.Read(buf); err != nil {
						c.Close()
						return
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String()
}

// 黑洞设备必须在空闲超时后静默丢弃：客户端套接字不关闭（写仍成功），
// 但读永远等不到数据，只能靠调用方自己的超时发现。
func TestBlackhole_SilentlyDropsWithoutClosing(t *testing.T) {
	upAddr := startSilentUpstream(t)

	store := events.NewStore(100)
	// 真实空闲 200ms，scale=1
	box := New(spec.MiddleboxSpec{
		Upstream: "svc", Mode: spec.MBBlackhole, Idle: 200 * time.Millisecond,
	}, upAddr, 1.0, store)
	if err := box.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(box.Stop)

	conn, err := net.Dial("tcp", box.ListenAddr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	// 先发一个字节建立流
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	// 等过设备空闲阈值（含 1/4 周期的检测粒度，留足余量）
	time.Sleep(450 * time.Millisecond)

	// 黑洞的关键特征：写不报错（数据进本机缓冲），套接字看起来还活着
	conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
	if _, err := conn.Write([]byte("after-drop")); err != nil {
		t.Fatalf("黑洞模式下写不应报错（静默丢弃），got %v", err)
	}
	// 但读必然超时——没有任何 RST/FIN 通知
	conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 16)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("黑洞后读应当超时，而不是收到数据")
	}

	// 设备应记录了一条 blackhole 掐流事件
	drops := store.Query(events.Filter{Kind: events.EvMBIdleDrop})
	if len(drops) != 1 || drops[0].CloseStyle != "blackhole" {
		t.Fatalf("应记录 1 条 blackhole 掐流事件，got %+v", drops)
	}
}

// FIN 设备掐流后客户端读应立即得到 EOF（与黑洞形成对照）。
func TestFIN_ClientGetsEOF(t *testing.T) {
	upAddr := startSilentUpstream(t)

	store := events.NewStore(100)
	box := New(spec.MiddleboxSpec{
		Upstream: "svc", Mode: spec.MBFin, Idle: 150 * time.Millisecond,
	}, upAddr, 1.0, store)
	if err := box.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(box.Stop)

	conn, err := net.Dial("tcp", box.ListenAddr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.Write([]byte("ping"))
	time.Sleep(400 * time.Millisecond)

	conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buf := make([]byte, 16)
	n, err := conn.Read(buf)
	if err == nil && n > 0 {
		t.Fatal("FIN 设备掐流后不应再有数据")
	}
	// 优雅关闭表现为 EOF（err 可能是 io.EOF 或带 0 字节）
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("FIN 模式应读到 EOF 而不是超时，说明设备没有真正关闭客户端套接字")
	}
}
