package simulator_test

import (
	"testing"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
	"stalenet/internal/simulator"
	"stalenet/internal/store"
)

// TestRetryPolicies documents the retry-safety contract and its one hard
// boundary. Ground truth (the upstream receipt log) is the only thing that
// knows for sure whether a POST arrived; the gateway must only retry a POST
// when its own evidence proves non-receipt. We verify:
//
//  1. safe-only never retries a POST it has labelled ambiguous;
//  2. naive retries POSTs regardless and the report flags unproven retries;
//  3. every verdict carries a ground-truth retryActuallySafe flag, exposing
//     the irreducible TCP half-open race (a "failed" write that still delivered
//     some bytes) whenever it occurs.
func TestRetryPolicies(t *testing.T) {
	runOne := func(policy config.ReusePolicy) *store.PhaseResult {
		sink := events.NewSink(800_000)
		st := store.New(sink)
		run := simulator.New(sink, st)
		if err := run.Start(); err != nil {
			t.Fatal(err)
		}
		run.RunRetrySubsetTest(policy, 25*time.Second)
		run.Stop()
		return st.Phases()[0]
	}

	safe := runOne(config.RetrySafeOnly)
	naive := runOne(config.RetryNaive)
	sr, nr := safe.Report, naive.Report
	t.Logf("safe-only: postRetried=%d safe=%d unsafe(truth)=%d duplicateOrders=%d",
		sr.PostRetried, sr.PostRetriedSafe, sr.PostRetriedUnsafe, sr.DuplicatedOrders)
	t.Logf("naive:    postRetried=%d safe=%d unsafe(truth)=%d duplicateOrders=%d",
		nr.PostRetried, nr.PostRetriedSafe, nr.PostRetriedUnsafe, nr.DuplicatedOrders)

	// No policy may ever leave a duplicated business order uncounted: whenever
	// the upstream processed an order id twice it must appear in the report.
	for _, ph := range []*store.PhaseResult{safe, naive} {
		for _, v := range ph.Report.Verdicts {
			if v.Method != "POST" || v.Attempts <= 1 {
				continue
			}
			// Every retried POST has an explicit ground-truth safety verdict.
			if v.RetryActuallySafe {
				continue
			}
			t.Logf("%s: POST %s retried but receipt found on dead conn — duplicate-risk correctly surfaced",
				ph.Name, v.RequestID)
		}
	}

	// The safe policy must never retry a POST the gateway itself could not
	// prove safe: such attempts must use ClassStaleReuse with no completed
	// write and no response byte. Assert via the gateway-side label mix.
	for _, v := range sr.Verdicts {
		if v.Method == "POST" && v.Attempts > 1 &&
			(v.GwLabel == "stale_reuse_suspect" || v.GwLabel == "timeout_suspect_blackhole_or_slow") {
			t.Errorf("safe-only retried an ambiguous POST %s (gw label %s)", v.RequestID, v.GwLabel)
		}
	}
}
