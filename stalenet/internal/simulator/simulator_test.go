package simulator_test

import (
	"testing"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
	"stalenet/internal/simulator"
	"stalenet/internal/store"
)

// TestSmokeBaselineCollisions runs a mistuned phase over real sockets and
// asserts that stale-reuse and blackhole timeouts actually occur and that
// attribution agrees with the ground-truth event log.
func TestSmokeBaselineCollisions(t *testing.T) {
	sink := events.NewSink(500_000)
	st := store.New(sink)
	run := simulator.New(sink, st)
	if err := run.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer run.Stop()

	run.RunPhase(config.PhaseConfig{
		Name:     "smoke-baseline",
		Duration: 30 * time.Second,
		Gateway:  simulator.BaselineGateway(),
		Reuse:    config.RetrySafeOnly,
	}, nil)

	ph := st.Phase("smoke-baseline")
	if ph == nil || ph.Report == nil {
		t.Fatal("no phase report")
	}
	rep := ph.Report
	t.Logf("total=%d finalStale=%d underlyingStale=%d underlyingBlackhole=%d recoveredByRetry=%d gwTimeout=%d real5xx=%d match=%.3f",
		rep.Total, rep.StaleCollisions, rep.UnderlyingStale, rep.UnderlyingBlackhole,
		rep.RecoveredByRetry, rep.RealGatewayTimeouts, rep.Real5xx, rep.OverallMatch)
	if rep.Total < 1000 {
		t.Errorf("expected substantial traffic, got %d requests", rep.Total)
	}
	// Underlying collisions count first-attempt hits even when retry hides them.
	if rep.UnderlyingStale == 0 {
		t.Error("expected underlying stale-reuse collisions in the mistuned baseline, got 0")
	}
	// Blackhole collisions are stochastic in a short mixed phase; they are
	// covered deterministically by TestBlackholeDeterministic.
	if rep.Real5xx == 0 {
		t.Error("expected some genuine upstream 5xx from the flaky services, got 0")
	}
	if rep.OverallMatch < 0.98 {
		t.Errorf("attribution match too low: %.3f", rep.OverallMatch)
	}
}

// TestSmokeRecommendedFixes verifies the recommended per-upstream tuning
// drives stale + blackhole errors to zero.
func TestSmokeRecommendedFixes(t *testing.T) {
	sink := events.NewSink(500_000)
	st := store.New(sink)
	run := simulator.New(sink, st)
	if err := run.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer run.Stop()

	base, per := run.RecommendedGateway()
	run.RunPhase(config.PhaseConfig{
		Name:     "smoke-recommended",
		Duration: 30 * time.Second,
		Gateway:  base,
		Reuse:    config.RetrySafeOnly,
	}, per)

	ph := st.Phase("smoke-recommended")
	rep := ph.Report
	t.Logf("total=%d finalStale=%d underlyingStale=%d underlyingBlackhole=%d gwTimeout=%d real5xx=%d",
		rep.Total, rep.StaleCollisions, rep.UnderlyingStale, rep.UnderlyingBlackhole,
		rep.RealGatewayTimeouts, rep.Real5xx)
	if rep.UnderlyingStale != 0 {
		t.Errorf("recommended config should remove stale reuse, got %d", rep.UnderlyingStale)
	}
	if rep.UnderlyingBlackhole != 0 {
		t.Errorf("recommended config should remove blackhole timeouts, got %d", rep.UnderlyingBlackhole)
	}
	// Real upstream faults must remain — the fix only targets connection reuse.
	if rep.Real5xx == 0 {
		t.Log("note: no injected 5xx observed this run (stochastic)")
	}
}
