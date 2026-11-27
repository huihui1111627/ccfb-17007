// Package traffic drives request load against the gateway with per-upstream
// arrival patterns. All requests go through the real pooled client over real
// sockets; the generator only decides *when* and *what* to send.
package traffic

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/gateway"
)

// Doer is anything that can execute a gateway request (the pooled client or
// a per-upstream dispatcher).
type Doer interface {
	Do(gateway.Request) *gateway.Outcome
}

// ResultSink receives each terminal outcome for storage/attribution.
type ResultSink func(*gateway.Outcome)

// Generator runs one worker per upstream.
type Generator struct {
	client   Doer
	cfgs     map[string]config.TrafficConfig
	phase    string
	sink     ResultSink
	stop     chan struct{}
	wg       sync.WaitGroup
	rng      *rand.Rand
	rngMu    sync.Mutex
	orderSeq atomic.Int64
}

func NewGenerator(c Doer, cfgs map[string]config.TrafficConfig, phase string, sink ResultSink) *Generator {
	return &Generator{client: c, cfgs: cfgs, phase: phase, sink: sink, stop: make(chan struct{}), rng: rand.New(rand.NewSource(time.Now().UnixNano()))}
}

func (g *Generator) Start() {
	for upstream, tc := range g.cfgs {
		g.wg.Add(1)
		go g.worker(upstream, tc)
	}
}

func (g *Generator) Stop() {
	close(g.stop)
	g.wg.Wait()
}

func (g *Generator) rand() float64 {
	g.rngMu.Lock()
	defer g.rngMu.Unlock()
	return g.rng.Float64()
}

// expGap returns an exponential gap with the given mean.
func (g *Generator) expGap(mean time.Duration) time.Duration {
	u := g.rand()
	if u < 1e-9 {
		u = 1e-9
	}
	return time.Duration(-float64(mean) * math.Log(u))
}

func (g *Generator) worker(upstream string, tc config.TrafficConfig) {
	defer g.wg.Done()
	for {
		switch tc.Pattern {
		case config.PatternBusy, config.PatternNormal, config.PatternSparse:
			gap := g.expGap(time.Duration(float64(time.Second) / tc.RateRPS))
			if !g.sleep(gap) {
				return
			}
			g.fire(upstream, tc)
		case config.PatternBursty:
			n := tc.BurstSize
			if n <= 0 {
				n = 10
			}
			for i := 0; i < n; i++ {
				if !g.sleep(g.expGap(20 * time.Millisecond)) {
					return
				}
				g.fire(upstream, tc)
			}
			if !g.sleep(jitter(tc.BurstQuiet, 0.25, g.rand)) {
				return
			}
		case config.PatternLongIdle:
			// Fire once, then stay quiet longer than any timeout in the topology.
			g.fire(upstream, tc)
			if !g.sleep(jitter(tc.IdleGap, 0.3, g.rand)) {
				return
			}
			g.fire(upstream, tc)
		case config.PatternGapped:
			// Deterministic fixed spacing: every request (after the first) reuses
			// a conn that has sat idle for IdleGap, so collisions reproduce run
			// after run. Fire immediately so a phase contains many cycles.
			g.fire(upstream, tc)
			if !g.sleep(tc.IdleGap) {
				return
			}
		}
	}
}

func jitter(base time.Duration, frac float64, rnd func() float64) time.Duration {
	d := float64(base)
	d += (rnd()*2 - 1) * frac * d
	if d < 0 {
		d = float64(base)
	}
	return time.Duration(d)
}

func (g *Generator) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-g.stop:
		return false
	case <-t.C:
		return true
	}
}

func (g *Generator) fire(upstream string, tc config.TrafficConfig) {
	method := "GET"
	path := "/ping"
	var body []byte
	var orderID string
	if g.rand() < tc.PostFraction {
		method = "POST"
		path = "/order"
		// A stable business order id per logical request. Retries reuse the
		// same gateway.Request (and thus the same order id), so the upstream
		// can detect a duplicated write.
		orderID = fmt.Sprintf("ord-%s-%d", upstream, g.orderSeq.Add(1))
		body = []byte(fmt.Sprintf(`{"item":"widget","orderId":%q}`, orderID))
	}
	out := g.client.Do(gateway.Request{Upstream: upstream, Method: method, Path: path, Body: body, OrderID: orderID})
	g.sink(out)
}
