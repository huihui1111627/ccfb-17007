// Package gateway 是模拟网关：为每个上游维护独立的真实 TCP 连接池，
// 自己实现 HTTP/1.1 客户端逻辑（不使用 net/http 的 Transport，以便精确
// 控制空闲超时、寿命、复用探测和 keepalive，并完整记录每次复用的上下文）。
package gateway

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/spec"
)

// 错误分类：这是网关"自己以为"的原因，truth 包会拿它和真值逐条对质。
const (
	ErrStaleReuse   = "stale_conn_reuse" // 复用到已被对端/设备关闭的连接（EOF/reset/broken pipe）
	ErrTimeout      = "gw_timeout"       // 网关自己的请求超时（黑洞、慢上游都可能落到这）
	ErrDial         = "dial_failed"      // 建连失败
	ErrUpstream5xx  = "upstream_5xx"     // 上游真的回了 5xx
	ErrProtocol     = "protocol_error"   // 响应解析失败
	ErrOtherIO      = "other_io_error"   // 其它 I/O 错误
	ErrOK           = ""                 // 成功
)

// pconn 池内一条连接及其完整生命周期上下文。
type pconn struct {
	id        string
	raw       net.Conn
	reader    *bufio.Reader // 与连接同寿命：回池后缓冲里的字节不能丢
	born      time.Time
	lastUsed  time.Time
	idleSince time.Time
	reqs      int
	closed    bool
	keepalive bool
}

func (c *pconn) age(now time.Time) time.Duration  { return now.Sub(c.born) }
func (c *pconn) idle(now time.Time) time.Duration { return now.Sub(c.idleSince) }

// pool 单个上游的连接池。
type pool struct {
	upstream string
	cfg      spec.GatewaySpec
	store    *events.Store
	dialAddr string // 可能是中间设备地址，也可能是上游直连地址
	scaleV   float64

	mu      sync.Mutex
	idle    []*pconn // LIFO：末尾取、末尾放，热连接集中在少数几条上，更贴近真实撞车
	active  int
	waiters []chan *pconn
	seq     int64
	closed  bool
}

type Client struct {
	store     *events.Store
	scale     float64
	mu        sync.Mutex
	pools     map[string]*pool
	dialAddrs map[string]string
	specs     map[string]spec.GatewaySpec
	stopOnce  sync.Once
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

func NewClient(store *events.Store, scale float64) *Client {
	c := &Client{
		store:     store,
		scale:     scale,
		pools:     map[string]*pool{},
		dialAddrs: map[string]string{},
		specs:     map[string]spec.GatewaySpec{},
		stopCh:    make(chan struct{}),
	}
	c.wg.Add(1)
	go c.reaper()
	return c
}

func (c *Client) scaled(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(float64(d) * c.scale)
}

// Configure 为一个上游安装连接池配置并指定拨号目标（中间设备或上游直连）。
// 阶段切换时会先关掉旧池再建新池。
func (c *Client) Configure(g spec.GatewaySpec, dialAddr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.pools[g.Upstream]; ok {
		old.shutdown()
	}
	p := &pool{
		upstream: g.Upstream,
		cfg:      g,
		store:    c.store,
		dialAddr: dialAddr,
		scaleV:   c.scale,
	}
	c.pools[g.Upstream] = p
	c.dialAddrs[g.Upstream] = dialAddr
	c.specs[g.Upstream] = g
}

func (c *Client) Stop() {
	c.stopOnce.Do(func() { close(c.stopCh) })
	c.mu.Lock()
	for _, p := range c.pools {
		p.shutdown()
	}
	c.mu.Unlock()
	c.wg.Wait()
}

// reaper 周期性回收超过空闲超时 / 最长寿命的池内连接。
// 扫描周期取全局最小池空闲超时的 1/4（下限 10ms、上限 100ms），
// 保证缩放后只剩几百毫秒的超短超时也能被及时回收。
func (c *Client) reaper() {
	defer c.wg.Done()
	interval := 100 * time.Millisecond
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case now := <-t.C:
			c.mu.Lock()
			ps := make([]*pool, 0, len(c.pools))
			minIdle := time.Duration(1 << 62)
			for _, p := range c.pools {
				ps = append(ps, p)
				if d := p.clientScaled(p.cfg.PoolIdle); d > 0 && d < minIdle {
					minIdle = d
				}
			}
			c.mu.Unlock()
			// 动态调节扫描周期：新配置更短时立刻收紧
			if want := minIdle / 4; want > 0 {
				if want < 10*time.Millisecond {
					want = 10 * time.Millisecond
				}
				if want > 100*time.Millisecond {
					want = 100 * time.Millisecond
				}
				if want != interval {
					interval = want
					t.Reset(interval)
				}
			}
			for _, p := range ps {
				p.reap(now)
			}
		}
	}
}

func (p *pool) shutdown() {
	p.mu.Lock()
	p.closed = true
	old := p.idle
	p.idle = nil
	for _, w := range p.waiters {
		close(w)
	}
	p.waiters = nil
	p.mu.Unlock()
	for _, c := range old {
		p.closeConn(c, "pool_shutdown")
	}
}

func (p *pool) reap(now time.Time) {
	idleTO := p.clientScaled(p.cfg.PoolIdle)
	life := p.clientScaled(p.cfg.PoolMaxLife)
	var victims, keep []*pconn
	p.mu.Lock()
	for _, c := range p.idle {
		switch {
		case life > 0 && c.age(now) >= life:
			victims = append(victims, c)
		case idleTO > 0 && c.idle(now) >= idleTO:
			victims = append(victims, c)
		default:
			keep = append(keep, c)
		}
	}
	p.idle = keep
	p.mu.Unlock()
	for _, c := range victims {
		reason := "pool_idle_timeout"
		if life > 0 && c.age(now) >= life {
			reason = "pool_max_life"
		}
		p.closeConn(c, reason)
	}
}

func (p *pool) clientScaled(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(float64(d) * p.scaleV)
}

// preCheck 非阻塞读探测：对端已 FIN/RST 时立刻可读，正常空闲连接读阻塞。
func (p *pool) preCheck(c *pconn) bool {
	if c.reader.Buffered() > 0 {
		// 正常 HTTP/1.1 空闲连接不会有多余字节，出现即协议异常/脏连接
		return false
	}
	raw := c.raw
	_ = raw.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
	one := make([]byte, 1)
	n, err := raw.Read(one)
	_ = raw.SetReadDeadline(time.Time{})
	if n > 0 {
		// HTTP/1.1 不会主动推数据，出现数据即协议异常
		return false
	}
	if err == nil {
		return false
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return true // 读超时 = 没有对端关闭信号，连接看起来还活着
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return false
	}
	return false // reset 等其它错误也按死连接处理
}

// getConn 取一条可用连接，没有就拨号；池满时排队等待。
// 注意必须用带标签的外层循环：探测失败后的 continue 要回到"重新加锁"的起点，
// 不能继续内层的 idle 遍历（否则会在未持锁时执行 Unlock）。
func (p *pool) getConn() (*pconn, error) {
outer:
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, errors.New("pool closed")
		}
		for len(p.idle) > 0 {
			c := p.idle[len(p.idle)-1]
			p.idle = p.idle[:len(p.idle)-1]
			idleFor := c.idle(time.Now())
			p.active++
			p.mu.Unlock()

			ok := true
			if p.cfg.PreCheck {
				ok = p.preCheck(c)
				p.store.Emit(events.Event{
					Kind:       events.EvGWPreCheck,
					Upstream:   p.upstream,
					ConnID:     c.id,
					PreCheckOK: ok,
					ConnIdleMS: idleFor.Milliseconds(),
					ConnAgeMS:  c.age(time.Now()).Milliseconds(),
				})
			}
			p.store.Emit(events.Event{
				Kind:      events.EvGWPoolGet,
				Upstream:  p.upstream,
				ConnID:    c.id,
				Reused:    true,
				ConnIdleMS: idleFor.Milliseconds(),
				ConnAgeMS: c.age(time.Now()).Milliseconds(),
				ConnRequests: c.reqs,
				KeepAlive: c.keepalive,
			})
			if !ok {
				p.closeConn(c, "precheck_failed")
				p.mu.Lock()
				p.active--
				p.mu.Unlock()
				continue outer // 重新加锁，再找 / 拨号
			}
			return c, nil
		}
		// 没有空闲连接
		if p.cfg.MaxConns <= 0 || p.active < p.cfg.MaxConns {
			p.active++
			p.mu.Unlock()
			c, err := p.dial()
			if err != nil {
				p.mu.Lock()
				p.active--
				p.mu.Unlock()
				return nil, err
			}
			return c, nil
		}
		// 池满，排队
		w := make(chan *pconn, 1)
		p.waiters = append(p.waiters, w)
		p.mu.Unlock()
		c, ok := <-w
		if !ok || c == nil {
			return nil, errors.New("pool closed while waiting")
		}
		// 连接由 putConn 直接交接，active 名额已随连接转移，这里不再增减
		if p.cfg.PreCheck && !p.preCheck(c) {
			p.closeConn(c, "precheck_failed")
			p.mu.Lock()
			p.active--
			p.mu.Unlock()
			continue outer
		}
		p.store.Emit(events.Event{
			Kind:      events.EvGWPoolGet,
			Upstream:  p.upstream,
			ConnID:    c.id,
			Reused:    true,
			ConnIdleMS: c.idle(time.Now()).Milliseconds(),
			ConnAgeMS: c.age(time.Now()).Milliseconds(),
			ConnRequests: c.reqs,
		})
		return c, nil
	}
}

func (p *pool) dial() (*pconn, error) {
	cfg := p.cfg
	timeout := p.dialScaled(cfg.DialTimeout)
	raw, err := net.DialTimeout("tcp", p.dialAddr, timeout)
	if err != nil {
		p.store.Emit(events.Event{
			Kind:        events.EvGWDial,
			Upstream:    p.upstream,
			ErrClass:    ErrDial,
			ErrText:     err.Error(),
			CloseReason: "dial_failed",
		})
		return nil, err
	}
	tc := raw.(*net.TCPConn)
	id := p.newConnID()
	ka := false
	if cfg.KeepAlive {
		ka = true
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(p.dialScaled(cfg.KeepAliveIdle))
		// Go 1.23+ 可精细配置探测间隔与次数
		_ = tc.SetKeepAliveConfig(net.KeepAliveConfig{
			Enable:   true,
			Idle:     p.dialScaled(cfg.KeepAliveIdle),
			Interval: p.dialScaled(cfg.KeepAliveInt),
			Count:    3,
		})
	}
	c := &pconn{
		id:        id,
		raw:       tc,
		reader:    bufio.NewReaderSize(tc, 8*1024),
		born:      time.Now(),
		lastUsed:  time.Now(),
		idleSince: time.Now(),
		keepalive: ka,
	}
	p.store.Emit(events.Event{
		Kind:      events.EvGWDial,
		Upstream:  p.upstream,
		ConnID:    id,
		KeepAlive: ka,
	})
	return c, nil
}

// putConn 归还连接。坏连接直接关，不进池；有排队者时直接交接（不经过 idle 列表，
// 避免重复入池和 active 双计数）。
func (p *pool) putConn(c *pconn, healthy bool, reason string) {
	now := time.Now()
	c.lastUsed = now
	c.idleSince = now
	if !healthy {
		p.closeConn(c, reason)
	}
	p.mu.Lock()
	// 调用方持有这条 active 连接，先释放它的名额
	p.active--
	if !healthy || p.closed {
		p.mu.Unlock()
		return
	}
	// 寿命已到的连接不回池
	life := p.clientScaled(p.cfg.PoolMaxLife)
	if life > 0 && c.age(now) >= life {
		p.mu.Unlock()
		p.closeConn(c, "pool_max_life")
		return
	}
	// 优先直接交接给排队者：名额从归还者转移，active 净值不变
	if len(p.waiters) > 0 {
		w := p.waiters[0]
		p.waiters = p.waiters[1:]
		p.active++
		w <- c
		p.mu.Unlock()
		return
	}
	p.idle = append(p.idle, c)
	p.mu.Unlock()
}

func (p *pool) closeConn(c *pconn, reason string) {
	if c.closed {
		return
	}
	c.closed = true
	_ = c.raw.Close()
	p.store.Emit(events.Event{
		Kind:        events.EvGWConnClose,
		Upstream:    p.upstream,
		ConnID:      c.id,
		CloseReason: reason,
		ConnAgeMS:   c.age(time.Now()).Milliseconds(),
		ConnIdleMS:  c.idle(time.Now()).Milliseconds(),
		ConnRequests: c.reqs,
		KeepAlive:   c.keepalive,
	})
}

func (p *pool) newConnID() string {
	n := atomic.AddInt64(&p.seq, 1)
	return "gw-" + p.upstream + "-" + strconv.FormatInt(n, 10)
}

func (p *pool) dialScaled(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(float64(d) * p.scaleV)
}
