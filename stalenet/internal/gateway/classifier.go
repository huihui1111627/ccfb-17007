package gateway

import "stalenet/internal/config"

// Class labels produced from gateway-observable evidence only. The ground
// truth (what actually happened) is established separately in package attrib
// from the full event log; here we mimic a real gateway diagnosing itself.
const (
	ClassOK             = "ok"
	ClassStaleReuse     = "stale_reuse_likely"
	ClassStaleSuspect   = "stale_reuse_suspect"
	ClassTimeoutSuspect = "timeout_suspect_blackhole_or_slow"
	ClassRealUpstream   = "real_upstream_5xx"
	ClassDialFailure    = "dial_failure"
	ClassOtherNetError  = "other_network_error"
)

// Classify turns one failed attempt into a label plus human-readable evidence.
func Classify(att attemptResult) (string, []string) {
	ev := append([]string{}, att.evidence...)

	// Dial failures never involve reuse.
	if att.connID == "" && att.err != nil {
		return ClassDialFailure, append(ev, "failure happened before any pooled connection was acquired")
	}

	// 1) Immediate EOF / RST on a reused connection.
	if att.reused && att.resetEOF && !att.isTimeout {
		if !att.wroteOK {
			ev = append(ev,
				"reused idle connection",
				"connection already closed before/while sending the request",
				"no request bytes could be fully transmitted -> request provably never reached the upstream")
			return ClassStaleReuse, ev
		}
		ev = append(ev,
			"reused idle connection reset by peer right after the write",
			"upstream logs show nothing (check ground truth): likely the conn was half-dead",
			"request MAY have reached the upstream -> ambiguous for non-idempotent methods")
		return ClassStaleSuspect, ev
	}

	// 2) Timeout. Two indistinguishable causes from the gateway's seat:
	//    a) a blackholed silently-dropped connection (request never arrived),
	//    b) a genuinely slow upstream that was processing all along.
	if att.isTimeout {
		ev = append(ev,
			"request deadline expired with zero (or partial) response",
			"candidate A: a middlebox/NAT silently dropped the idle conn and the request vanished",
			"candidate B: the upstream is alive but slower than the gateway timeout",
			"discriminator: does the ground-truth log contain a request_received for this request id?")
		return ClassTimeoutSuspect, ev
	}

	// 3) EOF/RST on a fresh (never-idle) connection: real upstream crash/reset.
	if att.resetEOF && !att.reused {
		ev = append(ev, "fresh connection reset immediately -> upstream-side failure, not pool reuse")
		return ClassOtherNetError, ev
	}

	ev = append(ev, "unclassified transport failure")
	return ClassOtherNetError, ev
}

// ClassifyRetrySafety is the policy-facing summary: which labels may be
// retried safely for idempotent vs non-idempotent requests.
func ClassifyRetrySafety(label string, method string) (retryOK bool, reason string) {
	idempotent := method == "GET" || method == "HEAD"
	switch label {
	case ClassStaleReuse:
		return true, "request provably never left the gateway (conn closed before full write); safe for any method"
	case ClassStaleSuspect:
		if idempotent {
			return true, "idempotent method: replay is safe even if the first attempt arrived"
		}
		return false, "the request may already have been processed; replaying a POST risks a duplicate order"
	case ClassTimeoutSuspect:
		if idempotent {
			return true, "idempotent method: replay safe; ground truth decides which timeout cause it was"
		}
		return false, "timeout gives no proof of non-receipt; the upstream may be mid-processing the POST"
	case ClassDialFailure:
		return true, "nothing was sent; safe to retry"
	default:
		if idempotent {
			return true, "idempotent method"
		}
		return false, "insufficient evidence to prove non-receipt"
	}
}

// ensure config import stays used when policy constants move
var _ = config.RetrySafeOnly
