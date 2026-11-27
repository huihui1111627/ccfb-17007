// Package simulator wires the real components together: upstream TCP servers,
// silent middleboxes, the pooled gateway client and the traffic generators,
// then runs experiment phases end to end and reconciles results.
package simulator

import (
	"sync"
	"time"

	"stalenet/internal/attrib"
	"stalenet/internal/config"
	"stalenet/internal/events"
	"stalenet/internal/gateway"
	"stalenet/internal/middlebox"
	"stalenet/internal/oracle"
	"stalenet/internal/recommend"
	"stalenet/internal/store"
	"stalenet/internal/topology"
	"stalenet/internal/traffic"
	"stalenet/internal/upstream"
)

// Runner owns the process-lifetime servers (they keep the same ports across
// phases) and rebuilds gateway/pool/traffic per phase.
type Runner struct {
	sink      *events.Sink
	st        *store.Store
	servers   map[string]*upstream.Server
	boxes     map[string]*middlebox.Box
	ups       []config.UpstreamConfig
	trafficCf map[string]config.TrafficConfig
	advice    []recommend.Advice

	mu            sync.Mutex
	running       bool
	currentPhase  string
	phaseStartSeq int64
}

func New(sink *events.Sink, st *store.Store) *Runner {
	ups, tc := topology.Build()
	st.SetTopology(ups, tc)
	return &Runner{
		sink:      sink,
		st:        st,
		servers:   map[string]*upstream.Server{},
		boxes:     map[string]*middlebox.Box{},
		ups:       ups,
		trafficCf: tc,
	}
}

// Start brings up every upstream and its optional middlebox on real sockets.
func (r *Runner) Start() error {
	for i := range r.ups {
		u := r.ups[i]
		srv := upstream.New(u, r.sink)
		if err := srv.Start(); err != nil {
			return err
		}
		r.servers[u.Name] = srv
		r.ups[i].ListenAddr = srv.Addr()
		if u.Middlebox != nil {
			box := middlebox.New(*u.Middlebox, srv.Addr(), u.Name, r.sink)
			if err := box.Start(); err != nil {
				return err
			}
			r.boxes[u.Name] = box
		}
	}
	r.advice = recommend.Build(r.ups, BaselineGateway())
	return nil
}

func (r *Runner) Stop() {
	for _, b := range r.boxes {
		b.Stop()
	}
	for _, s := range r.servers {
		s.Stop()
	}
}

func (r *Runner) Advice() []recommend.Advice               { return r.advice }
func (r *Runner) Upstreams() []config.UpstreamConfig       { return r.ups }
func (r *Runner) Traffic() map[string]config.TrafficConfig { return r.trafficCf }
func (r *Runner) Running() (bool, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.running, r.currentPhase
}

// BaselineGateway is the deliberately mis-tuned "what production looks like
// before the fix": one long idle timeout for every upstream regardless of
// their differing server/middlebox timeouts, no probe, no keepalive. At 60s
// it outlives the 5/10/30s server cuts and the 8/10s middlebox drops, so dead
// connections wait in the pool and get reused — the reported bug. Upstreams
// with 60/90s timeouts (nginx/go) are the safer control group.
func BaselineGateway() config.GatewayConfig {
	return config.GatewayConfig{
		PoolIdleTimeout:  60 * time.Second,
		PoolMaxLifetime:  5 * time.Minute,
		PoolMaxIdlePerUp: 16,
		DialTimeout:      time.Second,
		RequestTimeout:   2500 * time.Millisecond,
		PreUseProbe:      false,
	}
}

// RecommendedGateway applies per-upstream advice via overrides carried beside
// the shared config. The gateway accepts per-upstream probe/keepalive through
// its constructor; idle timeouts are applied by building one client per policy
// set — here we return the most common recommended value and per-upstream map.
func (r *Runner) RecommendedGateway() (config.GatewayConfig, map[string]config.GatewayConfig) {
	base := BaselineGateway()
	per := map[string]config.GatewayConfig{}
	for _, a := range r.advice {
		cfg := base
		cfg.PreUseProbe = a.UseProbe
		cfg.PoolIdleTimeout = a.RecommendedIdle
		cfg.PoolMaxLifetime = a.MaxLifetime
		cfg.TCPKeepAlive = a.KeepAlive
		cfg.TCPKeepAliveInt = a.KeepAlive
		per[a.Upstream] = cfg
	}
	// shared values for the phase record
	base.PreUseProbe = true
	return base, per
}

// Phases defines the experiment schedule.
func (r *Runner) Phases() []config.PhaseConfig {
	probeOnly := []string{}
	for _, a := range r.advice {
		if a.UseProbe {
			probeOnly = append(probeOnly, a.Upstream)
		}
	}
	return []config.PhaseConfig{
		{Name: "1-baseline-mistuned", Duration: 45 * time.Second, Gateway: BaselineGateway(), Reuse: config.RetrySafeOnly},
		{Name: "2-probe-only", Duration: 30 * time.Second, Gateway: config.GatewayConfig{
			PoolIdleTimeout: BaselineGateway().PoolIdleTimeout, PoolMaxLifetime: 5 * time.Minute,
			PoolMaxIdlePerUp: 16, DialTimeout: time.Second, RequestTimeout: 2500 * time.Millisecond, PreUseProbe: true,
		}, Reuse: config.RetrySafeOnly, ProbeOverrideUpstreams: probeOnly},
	}
}

// RunNamed maps dashboard buttons to phases. Retry experiments run on a
// representative subset so duplicate orders are easy to inspect.
func (r *Runner) RunNamed(name string) {
	switch name {
	case "baseline":
		r.RunPhase(config.PhaseConfig{Name: "1-baseline-mistuned", Duration: 45 * time.Second,
			Gateway: BaselineGateway(), Reuse: config.RetrySafeOnly}, nil)
	case "probe":
		ph := r.Phases()[1]
		r.RunPhase(ph, nil)
	case "recommended":
		base, per := r.RecommendedGateway()
		r.RunPhase(config.PhaseConfig{Name: "3-recommended-tuned", Duration: 45 * time.Second,
			Gateway: base, Reuse: config.RetrySafeOnly}, per)
	case "retry-safe":
		r.runRetry("4-retry-safe-only", config.RetrySafeOnly)
	case "retry-naive":
		r.runRetry("5-retry-naive", config.RetryNaive)
	}
}

// runRetry restricts traffic to a handful of collision-prone upstreams and
// compares the safe retry policy against the naive "retry everything" policy.
func (r *Runner) runRetry(name string, policy config.ReusePolicy) {
	subset := RetrySubset()
	r.runRetrySubset(name, policy, subset, 25*time.Second)
}

// RetrySubset is the collision-prone upstream set used by retry experiments.
func RetrySubset() map[string]bool {
	return map[string]bool{
		"python-requests-b": true, "go-mbox-rst-b": true,
		"go-mbox-blackhole-b": true, "java-jetty-b": true,
	}
}

// RunRetrySubsetTest exposes the retry-subset experiment to tests.
func (r *Runner) RunRetrySubsetTest(policy config.ReusePolicy, dur time.Duration) {
	r.runRetrySubset("retry-test-"+string(policy), policy, RetrySubset(), dur)
}

func (r *Runner) runRetrySubset(name string, policy config.ReusePolicy, subset map[string]bool, dur time.Duration) {
	// Use baseline gateway settings (mistuned) so collisions actually happen,
	// but drive only the chosen upstreams by temporarily filtering traffic.
	r.mu.Lock()
	full := r.trafficCf
	filtered := map[string]config.TrafficConfig{}
	for k, v := range full {
		if subset[k] {
			// ensure plenty of POSTs so duplicate risk is exercised
			v.PostFraction = 0.5
			filtered[k] = v
		}
	}
	r.trafficCf = filtered
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.trafficCf = full
		r.mu.Unlock()
	}()
	r.RunPhase(config.PhaseConfig{Name: name, Duration: dur,
		Gateway: BaselineGateway(), Reuse: policy}, nil)
}

// RunPhase executes one experiment phase. perUpGw, when non-nil, gives
// per-upstream gateway configs (recommended phase); otherwise phase.Gateway is
// used everywhere.
func (r *Runner) RunPhase(phase config.PhaseConfig, perUpGw map[string]config.GatewayConfig) {
	r.mu.Lock()
	r.running = true
	r.currentPhase = phase.Name
	r.phaseStartSeq = r.sink.LatestSeq()
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.running = false
		r.currentPhase = ""
		r.mu.Unlock()
	}()

	r.st.BeginPhase(phase.Name, phase.Gateway, phase.Reuse, r.ups)

	// One client per distinct gateway config so per-upstream tuning is real.
	clients := map[string]*gateway.Client{}

	// Group upstreams by config to share a client where possible.
	cfgKey := map[string]string{}
	keyToCfg := map[string]config.GatewayConfig{}
	keyToProbe := map[string][]string{}
	for _, u := range r.ups {
		gw := phase.Gateway
		if perUpGw != nil {
			gw = perUpGw[u.Name]
		}
		if phase.ProbeOverrideUpstreams != nil && contains(phase.ProbeOverrideUpstreams, u.Name) {
			gw.PreUseProbe = true
		}
		key := keyFor(gw)
		cfgKey[u.Name] = key
		keyToCfg[key] = gw
		for _, p := range phase.ProbeOverrideUpstreams {
			if p == u.Name {
				keyToProbe[key] = append(keyToProbe[key], u.Name)
			}
		}
	}
	for key, gw := range keyToCfg {
		c := gateway.NewClient("gw-"+key, gw, phase.Reuse, r.sink, keyToProbe[key])
		clients[key] = c
	}
	defer func() {
		for _, c := range clients {
			c.Stop()
		}
	}()

	// Point every client at the right dial target (middlebox addr if present).
	for _, u := range r.ups {
		addr := u.ListenAddr
		if box, ok := r.boxes[u.Name]; ok {
			addr = box.Addr()
		}
		clients[cfgKey[u.Name]].AddUpstream(u.Name, addr)
	}

	// Traffic generator feeding the per-upstream dispatcher. Outcomes are
	// collected in a mutex-protected slice (never a bounded channel): every
	// request must reach the reconciler or the ground-truth labels have gaps.
	var (
		outMu sync.Mutex
		all   []*gateway.Outcome
	)
	dg := newDispatcher(clients, cfgKey)
	gen := traffic.NewGenerator(dg, r.trafficCf, phase.Name, func(o *gateway.Outcome) {
		r.st.RecordOutcome(o)
		outMu.Lock()
		all = append(all, o)
		outMu.Unlock()
	})
	gen.Start()

	snapStop := make(chan struct{})
	var snapWg sync.WaitGroup
	snapWg.Add(1)
	go func() {
		defer snapWg.Done()
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-snapStop:
				return
			case <-t.C:
				for _, c := range clients {
					for _, u := range r.ups {
						if snap, ok := c.Snapshot(u.Name); ok {
							r.st.RecordPoolSnapshot(u.Name, snap)
						}
					}
				}
			}
		}
	}()

	time.Sleep(phase.Duration)
	gen.Stop()
	close(snapStop)
	snapWg.Wait()

	// Snapshot the complete outcome set for reconciliation.
	outMu.Lock()
	collected := all
	outMu.Unlock()

	// Ground-truth reconciliation over this phase's event slice.
	evs := r.sink.Since(r.phaseStartSeq)
	orderCount := func(upstream, orderID string) int {
		if srv, ok := r.servers[upstream]; ok {
			return srv.OrderCount(orderID)
		}
		return 0
	}
	report := attrib.BuildReport(phase.Name, evs, collected, orderCount)

	// Predictions for the offered load (expected req = observed total).
	preds := map[string]oracle.UpstreamModel{}
	totals := map[string]int64{}
	for _, o := range collected {
		totals[o.Upstream]++
	}
	for _, u := range r.ups {
		gw := keyToCfg[cfgKey[u.Name]]
		preds[u.Name] = oracle.Predict(oracle.Input{
			Upstream: u, Traffic: r.trafficCf[u.Name], Gateway: gw, ExpectedReqs: totals[u.Name],
		})
	}
	r.st.FinalizePhase(report, preds, orderCount)
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func keyFor(gw config.GatewayConfig) string {
	return gw.PoolIdleTimeout.String() + "|" + gw.PoolMaxLifetime.String() + "|" +
		boolStr(gw.PreUseProbe) + "|" + gw.TCPKeepAlive.String()
}

func boolStr(b bool) string {
	if b {
		return "1"
	}
	return "0"
}
