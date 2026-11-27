package gateway

import (
	"errors"
	"testing"
)

var errSentinel = errors.New("sentinel transport error")

func TestClassify(t *testing.T) {
	cases := []struct {
		name string
		att  attemptResult
		want string
	}{
		{
			"pre-send EOF on reused conn -> provably never arrived",
			attemptResult{connID: "c1", reused: true, resetEOF: true, wroteOK: false, gotAnyByte: false, err: errSentinel},
			ClassStaleReuse,
		},
		{
			"post-write RST on reused conn -> ambiguous",
			attemptResult{connID: "c1", reused: true, resetEOF: true, wroteOK: true, gotAnyByte: false, err: errSentinel},
			ClassStaleSuspect,
		},
		{
			"timeout -> blackhole or slow, indistinguishable at the gateway",
			attemptResult{connID: "c1", reused: true, isTimeout: true, wroteOK: true, err: errSentinel},
			ClassTimeoutSuspect,
		},
		{
			"reset on a fresh conn -> upstream failure, not pool reuse",
			attemptResult{connID: "c2", reused: false, resetEOF: true, wroteOK: true, err: errSentinel},
			ClassOtherNetError,
		},
		{
			"dial failure",
			attemptResult{connID: "", err: errors.New("dial: connection refused")},
			ClassDialFailure,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := Classify(tc.att)
			if got != tc.want {
				t.Errorf("Classify = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestRetrySafetyPost(t *testing.T) {
	// POST may only auto-retry when non-receipt is provable.
	if ok, _ := ClassifyRetrySafety(ClassStaleReuse, "POST"); !ok {
		t.Error("POST with proven non-receipt (stale_reuse) must be retry-safe")
	}
	if ok, _ := ClassifyRetrySafety(ClassStaleSuspect, "POST"); ok {
		t.Error("POST after a completed write must NOT be auto-retried")
	}
	if ok, _ := ClassifyRetrySafety(ClassTimeoutSuspect, "POST"); ok {
		t.Error("POST on timeout gives no non-receipt proof; must not auto-retry")
	}
	// GET is always replay-safe.
	if ok, _ := ClassifyRetrySafety(ClassTimeoutSuspect, "GET"); !ok {
		t.Error("idempotent GET should always be retryable")
	}
}
