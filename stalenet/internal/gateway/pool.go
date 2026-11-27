// Package gateway is a from-scratch HTTP/1.1 client with an instrumented
// per-upstream connection pool. Every pool decision (get, reuse, evict,
// retire) and every socket error is emitted as an event, so attribution can
// later be checked against the ground-truth log.
package gateway

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
)

// PooledConn is one TCP connection living in (or on loan from) a pool.
type PooledConn struct {
	id          string
	peerKey     string // remote addr:port, uniquely identifies the TCP 4-tuple leg
	c           net.Conn
	br          *bufio.Reader
	bw          *bufio.Writer
	createdAt   time.Time
	lastUsed    atomic.Int64 // unix nano of last completed request
	retired     atomic.Bool
	closeOnce   sync.Once
	closeReason string
}

func newPooledConn(id string, c net.Conn) *PooledConn {
	pc := &PooledConn{
		id: id, peerKey: c.RemoteAddr().String(),
		c: c, br: bufio.NewReader(c), bw: bufio.NewWriter(c), createdAt: time.Now(),
	}
	pc.lastUsed.Store(time.Now().UnixNano())
	return pc
}

func (pc *PooledConn) PeerKey() string { return pc.peerKey }

func (pc *PooledConn) age(now time.Time) time.Duration { return now.Sub(pc.createdAt) }
func (pc *PooledConn) idle(now time.Time) time.Duration {
	return now.Sub(time.Unix(0, pc.lastUsed.Load()))
}

func (pc *PooledConn) close(reason string) {
	pc.closeOnce.Do(func() {
		pc.retired.Store(true)
		pc.closeReason = reason
		_ = pc.c.Close()
	})
}

// Pool manages connections to one upstream target.
type Pool struct {
	upstream string
	addr     string // dial target (may be the middlebox)
	cfg      config.GatewayConfig
	sink     *events.Sink
	gwName   string

	mu      sync.Mutex
	idle    []*PooledConn // LIFO stack; head = most recently used
	active  int
	closed  bool
	connSeq int64

	// live metrics
	idleNow      atomic.Int64
	createdTotal atomic.Int64
	closedTotal  atomic.Int64
	reusedTotal  atomic.Int64
	staleProbes  atomic.Int64 // probe caught a dead conn before a request
}

func newPool(gwName, upstream, addr string, cfg config.GatewayConfig, sink *events.Sink) *Pool {
	return &Pool{gwName: gwName, upstream: upstream, addr: addr, cfg: cfg, sink: sink}
}

func (p *Pool) stop() {
	p.mu.Lock()
	p.closed = true
	conns := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, pc := range conns {
		pc.close("pool-shutdown")
	}
}

func (p *Pool) evictExpired(now time.Time) {
	var victims []*PooledConn
	p.mu.Lock()
	kept := p.idle[:0]
	for _, pc := range p.idle {
		if p.isExpired(pc, now) {
			victims = append(victims, pc)
			continue
		}
		kept = append(kept, pc)
	}
	p.idle = kept
	p.mu.Unlock()
	for _, pc := range victims {
		pc.close(fmt.Sprintf("reaper: idle=%s age=%s", pc.idle(now).Round(time.Millisecond), pc.age(now).Round(time.Millisecond)))
		p.closedTotal.Add(1)
		p.sink.Emit(events.Event{Kind: events.KindConnClosed, Upstream: p.upstream, GwConnID: pc.id,
			IdleMs: pc.idle(now).Milliseconds(), AgeMs: pc.age(now).Milliseconds(), Reason: "pool-eviction"})
	}
}

func (p *Pool) isExpired(pc *PooledConn, now time.Time) bool {
	if pc.retired.Load() {
		return true
	}
	if p.cfg.PoolMaxLifetime > 0 && pc.age(now) >= p.cfg.PoolMaxLifetime {
		return true
	}
	if p.cfg.PoolIdleTimeout > 0 && pc.idle(now) >= p.cfg.PoolIdleTimeout {
		return true
	}
	return false
}

// get returns a connection for exclusive use. Reused conns may be probed.
// A failed reuse (dead conn caught by probe) is reported as staleProbe and
// the pool transparently tries again, up to a few times.
func (p *Pool) get(preUseProbe bool) (*PooledConn, bool, error) {
	for attempts := 0; attempts < 3; attempts++ {
		pc, reused, err := p.takeOne()
		if err != nil {
			return nil, false, err
		}
		if !reused {
			return pc, false, nil
		}
		if !preUseProbe {
			return pc, true, nil
		}
		alive := p.probe(pc)
		if alive {
			return pc, true, nil
		}
		// Probe proved the conn is dead before any request byte was written.
		p.staleProbes.Add(1)
		p.sink.Emit(events.Event{Kind: events.KindConnClosed, Upstream: p.upstream, GwConnID: pc.id,
			IdleMs: pc.idle(time.Now()).Milliseconds(), AgeMs: pc.age(time.Now()).Milliseconds(),
			Reason: "pre-use-probe-dead"})
		pc.close("probe-dead")
		p.closedTotal.Add(1)
	}
	// Fall through to a fresh dial if the pool kept handing us corpses.
	pc, err := p.dialNew()
	return pc, false, err
}

// takeOne pops an idle conn or dials.
func (p *Pool) takeOne() (*PooledConn, bool, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, false, errors.New("pool closed")
	}
	for len(p.idle) > 0 {
		pc := p.idle[len(p.idle)-1]
		p.idle = p.idle[:len(p.idle)-1]
		if p.isExpired(pc, time.Now()) {
			p.mu.Unlock()
			pc.close("expired-on-checkout")
			p.closedTotal.Add(1)
			p.sink.Emit(events.Event{Kind: events.KindConnClosed, Upstream: p.upstream, GwConnID: pc.id,
				IdleMs: pc.idle(time.Now()).Milliseconds(), Reason: "expired-on-checkout"})
			p.mu.Lock()
			continue
		}
		p.active++
		p.mu.Unlock()
		p.reusedTotal.Add(1)
		return pc, true, nil
	}
	p.active++
	p.mu.Unlock()
	pc, err := p.dialNew()
	if err != nil {
		p.mu.Lock()
		p.active--
		p.mu.Unlock()
		return nil, false, err
	}
	return pc, false, nil
}

func (p *Pool) dialNew() (*PooledConn, error) {
	d := net.Dialer{Timeout: p.cfg.DialTimeout}
	if p.cfg.TCPKeepAlive > 0 {
		d.KeepAlive = p.cfg.TCPKeepAlive
	}
	c, err := d.Dial("tcp", p.addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok && p.cfg.TCPKeepAlive > 0 {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(p.cfg.TCPKeepAlive)
	}
	p.mu.Lock()
	p.connSeq++
	id := fmt.Sprintf("%s-c%d", p.upstream, p.connSeq)
	p.mu.Unlock()
	pc := newPooledConn(id, c)
	p.createdTotal.Add(1)
	p.sink.Emit(events.Event{Kind: events.KindConnDialed, Upstream: p.upstream, GwConnID: id})
	return pc, nil
}

// put returns a conn to the pool or retires it.
func (p *Pool) put(pc *PooledConn, reusable bool, reason string) {
	now := time.Now()
	pc.lastUsed.Store(now.UnixNano())
	p.mu.Lock()
	p.active--
	if p.closed || !reusable || pc.retired.Load() || p.isExpired(pc, now) {
		p.mu.Unlock()
		pc.close(reason)
		p.closedTotal.Add(1)
		p.sink.Emit(events.Event{Kind: events.KindConnClosed, Upstream: p.upstream, GwConnID: pc.id,
			IdleMs: pc.idle(now).Milliseconds(), AgeMs: pc.age(now).Milliseconds(), Reason: reason})
		return
	}
	if p.cfg.PoolMaxIdlePerUp > 0 && len(p.idle) >= p.cfg.PoolMaxIdlePerUp {
		p.mu.Unlock()
		pc.close("idle-pool-full")
		p.closedTotal.Add(1)
		return
	}
	p.idle = append(p.idle, pc)
	p.mu.Unlock()
}

// probe does a zero-impact liveness check: a short-deadline Read that only
// succeeds (returning data/EOF/reset) when the peer has sent something.
// A timeout means "no data" which for an idle keep-alive conn means alive.
func (p *Pool) probe(pc *PooledConn) bool {
	deadline := 15 * time.Millisecond
	_ = pc.c.SetReadDeadline(time.Now().Add(deadline))
	one := make([]byte, 1)
	n, err := pc.br.Read(one)
	_ = pc.c.SetReadDeadline(time.Time{})
	if n > 0 {
		// Unsolicited data on an idle conn is not a valid HTTP response; treat as broken.
		return false
	}
	if err == nil {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true // silent: peer has not closed; best-effort alive
	}
	// EOF / connection reset / broken pipe => peer closed the idle conn.
	return false
}

// reaper evicts idle/aged conns from the idle list on a fixed tick. This
// mirrors how production transports (e.g. Go's http.Transport) sweep idle
// connections asynchronously.
func (p *Pool) reaper(stop <-chan struct{}) {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-t.C:
			p.evictExpired(now)
		}
	}
}

func (p *Pool) snapshot() PoolSnapshot {
	p.mu.Lock()
	idle := len(p.idle)
	active := p.active
	p.mu.Unlock()
	p.idleNow.Store(int64(idle))
	return PoolSnapshot{
		Upstream: p.upstream, IdleConns: idle, ActiveConns: active,
		Created: p.createdTotal.Load(), Closed: p.closedTotal.Load(),
		Reused: p.reusedTotal.Load(), StaleProbes: p.staleProbes.Load(),
	}
}

// PoolSnapshot is a JSON-friendly counter set.
type PoolSnapshot struct {
	Upstream    string `json:"upstream"`
	IdleConns   int    `json:"idleConns"`
	ActiveConns int    `json:"activeConns"`
	Created     int64  `json:"created"`
	Closed      int64  `json:"closed"`
	Reused      int64  `json:"reused"`
	StaleProbes int64  `json:"staleProbes"`
}
