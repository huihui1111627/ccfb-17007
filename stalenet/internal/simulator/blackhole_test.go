package simulator_test

import (
	"testing"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
	"stalenet/internal/simulator"
	"stalenet/internal/store"
)

// TestBlackholeDeterministic drives a long enough mistuned phase that the
// 10s blackhole drop is crossed many times, asserting the silent-drop ->
// gateway-timeout path is observed and correctly attributed.
func TestBlackholeDeterministic(t *testing.T) {
	sink := events.NewSink(800_000)
	st := store.New(sink)
	run := simulator.New(sink, st)
	if err := run.Start(); err != nil {
		t.Fatal(err)
	}
	defer run.Stop()

	run.RunPhase(config.PhaseConfig{
		Name:     "blackhole-det",
		Duration: 40 * time.Second, // >2 cycles of the 14s gapped blackhole upstream
		Gateway:  simulator.BaselineGateway(),
		Reuse:    config.RetryOff, // do not paper over the failure
	}, nil)

	rep := st.Phase("blackhole-det").Report
	t.Logf("underlyingStale=%d underlyingBlackhole=%d finalBlackhole=%d",
		rep.UnderlyingStale, rep.UnderlyingBlackhole, rep.BlackholeTimeouts)
	if rep.BlackholeTimeouts == 0 && rep.UnderlyingBlackhole == 0 {
		t.Fatal("expected at least one blackhole timeout from the silent middlebox")
	}
	// Every blackhole verdict must agree with the gateway's ambiguous-timeout label.
	for _, v := range rep.Verdicts {
		if v.TruthLabel == string(events.GTBlackholeTimeout) &&
			v.GwLabel != "timeout_suspect_blackhole_or_slow" {
			t.Errorf("blackhole mislabelled as %s", v.GwLabel)
		}
	}
}
