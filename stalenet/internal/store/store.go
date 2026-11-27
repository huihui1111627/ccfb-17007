// Package store holds simulation results in memory for the dashboard:
// phase reports, per-upstream counters, connection lifetime/idle histograms
// and an error timeline.
package store

import (
	"sort"
	"sync"
	"time"

	"stalenet/internal/attrib"
	"stalenet/internal/config"
	"stalenet/internal/events"
	"stalenet/internal/gateway"
	"stalenet/internal/oracle"
)

// UpstreamStats is the rolled-up view for one upstream in one phase.
type UpstreamStats struct {
	Name      string  `json:"name"`
	Profile   string  `json:"profile"`
	Total     int64   `json:"total"`
	Success   int64   `json:"success"`
	Errors    int64   `json:"errors"`
	ErrorRate float64 `json:"errorRate"`
	Stale     int64   `json:"stale"`
	Blackhole int64   `json:"blackhole"`
	GwTimeout int64   `json:"gwTimeout"`
	Real5xx   int64   `json:"real5xx"`
	DialFail  int64   `json:"dialFail"`
	// Underlying first-attempt collisions, including ones retry recovered —
	// this is the apples-to-apples counterpart of the oracle prediction.
	UnderlyingStale     int64                `json:"underlyingStale"`
	UnderlyingBlackhole int64                `json:"underlyingBlackhole"`
	RecoveredByRetry    int64                `json:"recoveredByRetry"`
	Retried             int64                `json:"retried"`
	DuplicateOrders     int64                `json:"duplicateOrders"`
	Pool                gateway.PoolSnapshot `json:"pool"`
	Pred                oracle.UpstreamModel `json:"prediction"`
	MeanLatencyMs       float64              `json:"meanLatencyMs"`
	P95LatencyMs        float64              `json:"p95LatencyMs"`
}

// PhaseResult bundles everything produced by one experiment run.
type PhaseResult struct {
	Name       string                    `json:"name"`
	StartedAt  time.Time                 `json:"startedAt"`
	EndedAt    time.Time                 `json:"endedAt"`
	GatewayCfg config.GatewayConfig      `json:"gatewayCfg"`
	Policy     config.ReusePolicy        `json:"policy"`
	Report     *attrib.Report            `json:"report"`
	Stats      map[string]*UpstreamStats `json:"stats"`
	// histograms (millisecond buckets)
	ConnLifetimeHist  map[string]Histogram    `json:"connLifetimeHist"` // upstream -> hist
	ConnIdleAtUseHist map[string]Histogram    `json:"connIdleAtUseHist"`
	Errors            []ErrorPoint            `json:"errors"`
	Config            []config.UpstreamConfig `json:"config"`
}

// ErrorPoint is one failure on the timeline.
type ErrorPoint struct {
	At        time.Time `json:"at"`
	Upstream  string    `json:"upstream"`
	RequestID string    `json:"requestId"`
	GwLabel   string    `json:"gwLabel"`
	Truth     string    `json:"truthLabel"`
	IdleMs    int64     `json:"idleMs"`
	AgeMs     int64     `json:"ageMs"`
	Reused    bool      `json:"reused"`
	Method    string    `json:"method"`
}

// Histogram is a sparse fixed-width bucket histogram.
type Histogram struct {
	BucketMs int64   `json:"bucketMs"`
	Counts   []int64 `json:"counts"`
}

func (h *Histogram) add(v int64) {
	if v < 0 {
		v = 0 // clock-scheduling races can yield a tiny negative idle delta
	}
	idx := v / h.BucketMs
	for int64(len(h.Counts)) <= idx {
		h.Counts = append(h.Counts, 0)
	}
	h.Counts[idx]++
}

// Store is the process-wide result holder.
type Store struct {
	mu           sync.RWMutex
	phases       []*PhaseResult
	current      *PhaseResult
	upstreamCfgs []config.UpstreamConfig
	trafficCfgs  map[string]config.TrafficConfig
	events       *events.Sink
}

func New(sink *events.Sink) *Store {
	return &Store{events: sink, trafficCfgs: map[string]config.TrafficConfig{}}
}

func (s *Store) SetTopology(ups []config.UpstreamConfig, tc map[string]config.TrafficConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upstreamCfgs = ups
	s.trafficCfgs = tc
}

func (s *Store) BeginPhase(name string, gw config.GatewayConfig, policy config.ReusePolicy, ups []config.UpstreamConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pr := &PhaseResult{
		Name: name, StartedAt: time.Now(), GatewayCfg: gw, Policy: policy,
		Stats:             map[string]*UpstreamStats{},
		ConnLifetimeHist:  map[string]Histogram{},
		ConnIdleAtUseHist: map[string]Histogram{},
		Config:            ups,
	}
	for _, u := range ups {
		pr.Stats[u.Name] = &UpstreamStats{Name: u.Name, Profile: u.Profile}
		pr.ConnLifetimeHist[u.Name] = Histogram{BucketMs: 100}
		pr.ConnIdleAtUseHist[u.Name] = Histogram{BucketMs: 100}
	}
	s.current = pr
}

// RecordOutcome updates live counters while a phase runs.
func (s *Store) RecordOutcome(o *gateway.Outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pr := s.current
	if pr == nil {
		return
	}
	st := pr.Stats[o.Upstream]
	if st == nil {
		st = &UpstreamStats{Name: o.Upstream}
		pr.Stats[o.Upstream] = st
	}
	st.Total++
	if o.ErrClass == gateway.ClassOK {
		st.Success++
	} else {
		st.Errors++
		pr.Errors = append(pr.Errors, ErrorPoint{
			At: time.Now(), Upstream: o.Upstream, RequestID: o.RequestID,
			GwLabel: o.ErrClass, IdleMs: o.IdleMsAtUse, AgeMs: o.ConnAgeMs,
			Reused: o.ReusedConn, Method: o.Method,
		})
	}
	if o.Attempts > 1 {
		st.Retried++
	}
	if st.Total > 0 {
		st.ErrorRate = float64(st.Errors) / float64(st.Total)
	}
	// latency (running approximation; exact quantiles computed at finalize)
	st.MeanLatencyMs += float64(o.TotalLatencyMs)
}

// RecordPoolSnapshot stores a pool counter snapshot.
func (s *Store) RecordPoolSnapshot(upstream string, snap gateway.PoolSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current != nil && s.current.Stats[upstream] != nil {
		s.current.Stats[upstream].Pool = snap
	}
}

// FinalizePhase closes a phase, attaches the report, predictions and histograms.
func (s *Store) FinalizePhase(report *attrib.Report, preds map[string]oracle.UpstreamModel, orderCount func(string, string) int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pr := s.current
	if pr == nil {
		return
	}
	pr.EndedAt = time.Now()
	pr.Report = report

	// fold verdicts into per-upstream truth counters and the error timeline
	for i := range report.Verdicts {
		v := &report.Verdicts[i]
		st := pr.Stats[v.Upstream]
		if st == nil {
			continue
		}
		switch v.TruthLabel {
		case string(events.GTStaleReuse), string(events.GTStaleSuspect):
			st.Stale++
		case string(events.GTBlackholeTimeout):
			st.Blackhole++
		case string(events.GTGatewayTimeout):
			st.GwTimeout++
		case string(events.GTUpstream5xx):
			st.Real5xx++
		case string(events.GTDialFailure):
			st.DialFail++
		}
		// Underlying first-attempt collision counts (same basis as prediction).
		switch v.UnderlyingTruth {
		case string(events.GTStaleReuse), string(events.GTStaleSuspect):
			st.UnderlyingStale++
		case string(events.GTBlackholeTimeout):
			st.UnderlyingBlackhole++
		}
		if v.RecoveredByRetry {
			st.RecoveredByRetry++
		}
		if v.Attempts > 1 && v.Method == "POST" {
			if cnt := orderCount(v.Upstream, v.RequestID); cnt >= 2 {
				st.DuplicateOrders += int64(cnt - 1)
			}
		}
	}
	// Backfill the ground-truth label onto each live-recorded error point so
	// the timeline shows what the error actually was (the label is only known
	// after reconciliation against the full event log).
	truthByReq := map[string]string{}
	for _, v := range report.Verdicts {
		truthByReq[v.RequestID] = v.TruthLabel
	}
	for i := range pr.Errors {
		if t, ok := truthByReq[pr.Errors[i].RequestID]; ok {
			pr.Errors[i].Truth = t
		}
	}
	// attach predictions and normalize means
	for name, st := range pr.Stats {
		if p, ok := preds[name]; ok {
			st.Pred = p
		}
		if st.Total > 0 {
			st.MeanLatencyMs /= float64(st.Total)
			st.ErrorRate = float64(st.Errors) / float64(st.Total)
		}
	}
	s.buildHistograms(pr)
	s.phases = append(s.phases, pr)
	s.current = nil
}

// buildHistograms derives conn lifetime and idle-at-reuse distributions from
// the raw ground-truth event log.
func (s *Store) buildHistograms(pr *PhaseResult) {
	evs := s.events.All()
	dialAt := map[string]time.Time{}
	closeAt := map[string]time.Time{}
	for _, e := range evs {
		if e.Phase != "" && e.Phase != pr.Name {
			continue
		}
		switch e.Kind {
		case events.KindConnDialed:
			dialAt[e.GwConnID] = e.At
		case events.KindConnClosed:
			if _, ok := closeAt[e.GwConnID]; !ok {
				closeAt[e.GwConnID] = e.At
			}
		}
	}
	for id, t0 := range dialAt {
		t1, ok := closeAt[id]
		if !ok {
			t1 = pr.EndedAt
		}
		up := upstreamOfConn(id)
		h := pr.ConnLifetimeHist[up]
		h.add(t1.Sub(t0).Milliseconds())
		pr.ConnLifetimeHist[up] = h
	}
	// idle-at-reuse comes from request_sent events carrying idle_ms
	for _, e := range evs {
		if e.Kind != events.KindRequestSent || e.IdleMs <= 0 {
			continue
		}
		if e.Phase != "" && e.Phase != pr.Name {
			continue
		}
		h := pr.ConnIdleAtUseHist[e.Upstream]
		h.add(e.IdleMs)
		pr.ConnIdleAtUseHist[e.Upstream] = h
	}
}

func upstreamOfConn(id string) string {
	for i := len(id) - 1; i >= 0; i-- {
		if id[i] == '-' {
			return id[:i]
		}
	}
	return id
}

// ---- read API for the dashboard ----

func (s *Store) Phases() []*PhaseResult {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*PhaseResult, len(s.phases))
	copy(out, s.phases)
	if s.current != nil {
		out = append(out, s.current)
	}
	return out
}

func (s *Store) Phase(name string) *PhaseResult {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, p := range s.phases {
		if p.Name == name {
			return p
		}
	}
	if s.current != nil && s.current.Name == name {
		return s.current
	}
	return nil
}

func (s *Store) Current() *PhaseResult {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current
}

func (s *Store) Topology() ([]config.UpstreamConfig, map[string]config.TrafficConfig) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]config.UpstreamConfig, len(s.upstreamCfgs))
	copy(out, s.upstreamCfgs)
	return out, s.trafficCfgs
}

// RecentErrors returns the last n error points across phases (newest first).
func (s *Store) RecentErrors(n int) []ErrorPoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var all []ErrorPoint
	for _, p := range s.phases {
		all = append(all, p.Errors...)
	}
	if s.current != nil {
		all = append(all, s.current.Errors...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].At.After(all[j].At) })
	if len(all) > n {
		all = all[:n]
	}
	return all
}
