// Package middlebox 模拟网关和上游之间的四层设备（LB / NAT / 防火墙）。
// 它是一个真实的 TCP 转发器：网关连到设备监听口，设备另拨一条 TCP 到上游，
// 双向透传字节。设备为每条"流"维护空闲计时器，到期后按模式处理：
//
//	fin       —— 两端优雅关闭（客户端读得到 EOF，容易被网关探测发现）
//	rst       —— 两端直接 RST（SO_LINGER=0），客户端得到 connection reset
//	blackhole —— 静默丢弃：两端套接字都不关，只是停止转发并丢弃后续字节，
//	             模拟 NAT 表项过期 / 设备静默丢流；客户端的写在内核缓冲里
//	             成功返回，读则永远等不到响应，最终只能靠请求超时发现。
//
// 关于 keepalive：真实 NAT 设备看到任何流量（含 TCP keepalive 探测）都会
// 刷新流表空闲计时。用户态进程拿不到内核级的保活探测时间点，因此本模拟
// 通过 SetKeepAliveAware 开关让设备在"网关开启 keepalive"时把保活流量
// 视为刷新信号（控制面模拟，非真实线速行为），并在事件/文档中明确标注。
package middlebox

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/spec"
)

type Box struct {
	spec       spec.MiddleboxSpec
	targetAddr string
	scale      float64
	store      *events.Store
	ln         net.Listener
	wg         sync.WaitGroup
	closed     atomic.Bool
	flowN      int64
	stopCh     chan struct{}

	flowMu sync.Mutex
	flows  map[*flow]struct{}

	kaAware atomic.Bool // 网关 keepalive 是否应刷新设备空闲计时
}

func New(s spec.MiddleboxSpec, targetAddr string, scale float64, store *events.Store) *Box {
	return &Box{
		spec:       s,
		targetAddr: targetAddr,
		scale:      scale,
		store:      store,
		stopCh:     make(chan struct{}),
		flows:      map[*flow]struct{}{},
	}
}

func (b *Box) trackFlow(f *flow) {
	b.flowMu.Lock()
	b.flows[f] = struct{}{}
	b.flowMu.Unlock()
}

func (b *Box) untrackFlow(f *flow) {
	b.flowMu.Lock()
	delete(b.flows, f)
	b.flowMu.Unlock()
}

func (b *Box) Start() error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	b.ln = ln
	b.spec.ListenAddr = ln.Addr().String()
	b.wg.Add(1)
	go b.serve()
	return nil
}

func (b *Box) ListenAddr() string { return b.spec.ListenAddr }

func (b *Box) SetKeepAliveAware(v bool) { b.kaAware.Store(v) }

func (b *Box) Stop() {
	b.closed.Store(true)
	close(b.stopCh)
	_ = b.ln.Close()
	// 强制关闭所有在途流（含黑洞流），打断阻塞 Read，避免 goroutine 泄漏
	b.flowMu.Lock()
	for f := range b.flows {
		f.forceCloseSockets()
	}
	b.flowMu.Unlock()
	b.wg.Wait()
}

func (b *Box) serve() {
	defer b.wg.Done()
	for {
		c, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.wg.Add(1)
		go b.handleFlow(c)
	}
}

// flow 是一条双向转发流及其空闲计时状态。
type flow struct {
	box       *Box
	id        int64
	connID    string
	client    net.Conn // 网关侧
	upstream  net.Conn // 上游侧
	lastActive atomic.Int64 // unix nano
	dropped   atomic.Bool
	once      sync.Once
	stopOnce  sync.Once // 设备关停时独立于 drop 强制执行一次
}

func (b *Box) handleFlow(client net.Conn) {
	defer b.wg.Done()
	up, err := net.DialTimeout("tcp", b.targetAddr, 2*time.Second)
	if err != nil {
		_ = client.Close()
		return
	}
	f := &flow{box: b, id: atomic.AddInt64(&b.flowN, 1), client: client, upstream: up}
	f.lastActive.Store(time.Now().UnixNano())
	b.trackFlow(f)
	defer b.untrackFlow(f)

	b.store.Emit(events.Event{
		Kind:     events.EvMBFlow,
		Upstream: b.spec.Upstream,
		MBMode:   string(b.spec.Mode),
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go f.copy(f.client, f.upstream, true, &wg)
	go f.copy(f.upstream, f.client, false, &wg)

	// 空闲计时器：每 1/4 个超时周期检查一次
	idle := time.Duration(float64(b.spec.Idle) * b.scale)
	ticker := time.NewTicker(idle / 4)
	defer ticker.Stop()
	go func() {
		for {
			select {
			case <-b.stopCh:
				return // 套接字由 Box.Stop 统一强制关闭
			case <-ticker.C:
			}
			if f.dropped.Load() {
				return
			}
			// 控制面模拟：网关开启 TCP keepalive 且探测间隔短于设备空闲阈值时，
			// 真实设备会被保活探测持续刷新流表，空闲计时永不走完。
			// 注意这只保 gw<->box 这一段：box->upstream 是另一条套接字，
			// 上游自己的空闲超时不受影响（仍由更短的网关池空闲超时规避）。
			if b.kaAware.Load() {
				f.touch()
				continue
			}
			idleFor := time.Duration(time.Now().UnixNano() - f.lastActive.Load())
			if idleFor >= idle {
				f.drop()
				return
			}
		}
	}()

	wg.Wait()
	f.drop() // 正常断开时清理套接字（已 drop 则 no-op）
}

// copy 单向透传。client->upstream 方向顺手嗅探第一个请求里的 X-Lab-Conn，
// 让设备事件也能和网关连接对上。
func (f *flow) copy(dst, src net.Conn, sniff bool, wg *sync.WaitGroup) {
	defer wg.Done()
	buf := make([]byte, 32*1024)
	var sniffed bool
	for {
		n, err := src.Read(buf)
		if n > 0 {
			f.touch()
			if sniff && !sniffed {
				sniffed = true
				if id := sniffConnID(buf[:n]); id != "" {
					f.connID = id
				}
			}
			if f.dropped.Load() {
				// 黑洞模式：读到的字节直接丢弃，不转发
				continue
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (f *flow) touch() {
	f.lastActive.Store(time.Now().UnixNano())
}

// drop 按设备模式掐流，只执行一次。
func (f *flow) drop() {
	f.once.Do(func() {
		f.dropped.Store(true)
		b := f.box
		mode := b.spec.Mode
		b.store.Emit(events.Event{
			Kind:        events.EvMBIdleDrop,
			Upstream:    b.spec.Upstream,
			ConnID:      f.connID,
			MBMode:      string(mode),
			CloseStyle:  string(mode),
			CloseReason: "mb_idle",
		})
		switch mode {
		case spec.MBBlackhole:
			// 静默：两个套接字都不关，只停止转发（copy 循环看到 dropped 后丢字节）。
			// 留一个很长的读截止时间避免 goroutine 永久挂住；设备 Stop 会
			// 通过 forceCloseSockets 无条件关闭，实验结束不泄漏 goroutine。
			_ = f.client.SetDeadline(time.Now().Add(10 * time.Minute))
			_ = f.upstream.SetDeadline(time.Now().Add(10 * time.Minute))
		case spec.MBRst:
			if tc, ok := f.client.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			if tc, ok := f.upstream.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = f.client.Close()
			_ = f.upstream.Close()
		default: // fin / none
			_ = f.client.Close()
			_ = f.upstream.Close()
		}
	})
}

// forceCloseSockets 设备关停时无条件关闭套接字，打断黑洞模式下阻塞的 Read。
func (f *flow) forceCloseSockets() {
	f.stopOnce.Do(func() {
		f.dropped.Store(true)
		_ = f.client.Close()
		_ = f.upstream.Close()
	})
}

func sniffConnID(b []byte) string {
	const key = "X-Lab-Conn:"
	s := string(b)
	for i := 0; i+len(key) <= len(s); i++ {
		if eqFold(s[i:i+len(key)], key) {
			rest := s[i+len(key):]
			for len(rest) > 0 && (rest[0] == ' ' || rest[0] == '\t') {
				rest = rest[1:]
			}
			end := 0
			for end < len(rest) && rest[end] != '\r' && rest[end] != '\n' {
				end++
			}
			return rest[:end]
		}
	}
	return ""
}

func eqFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x >= 'a' && x <= 'z' {
			x -= 32
		}
		if y >= 'a' && y <= 'z' {
			y -= 32
		}
		if x != y {
			return false
		}
	}
	return true
}
