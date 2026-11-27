// Package oracle predicts stale-connection collisions from configuration and
// the offered traffic distribution — before or independently of the run.
// The simulator later compares these predictions against measured counts and
// the ground-truth event log.
package oracle

import (
	"fmt"
	"math"
	"time"

	"stalenet/internal/config"
)

// UpstreamModel is the prediction for one upstream inside one phase.
type UpstreamModel struct {
	Upstream          string             `json:"upstream"`
	GatewayIdle       time.Duration      `json:"gatewayIdle"`
	GatewayMaxLife    time.Duration      `json:"gatewayMaxLife"`
	ServerIdle        time.Duration      `json:"serverIdle"`
	MiddleboxDrop     time.Duration      `json:"middleboxDrop"` // 0 = none
	EffectiveCut      time.Duration      `json:"effectiveCut"`  // min of the silent cuts
	EffectiveCause    string             `json:"effectiveCause"`
	Signal            config.CloseSignal `json:"signal"`
	DangerWindow      time.Duration      `json:"dangerWindow"` // cut .. gateway idle (only when G > cut)
	MeanGap           time.Duration      `json:"meanGap"`
	GapP90            time.Duration      `json:"gapP90"`
	ProbIdleBeyondCut float64            `json:"probIdleBeyondCut"`
	PredErrorRate     float64            `json:"predErrorRate"` // fraction of all requests predicted to fail
	PredStaleCount    int64              `json:"predStaleCount"`
	ExpectedRequests  int64              `json:"expectedRequests"`
	RiskLevel         string             `json:"riskLevel"`
	Notes             []string           `json:"notes"`
}

// Input bundles everything the model needs for one upstream.
type Input struct {
	Upstream     config.UpstreamConfig
	Traffic      config.TrafficConfig
	Gateway      config.GatewayConfig
	ExpectedReqs int64
}

// Predict computes the a-priori prediction.
func Predict(in Input) UpstreamModel {
	gIdle := in.Gateway.PoolIdleTimeout
	gLife := in.Gateway.PoolMaxLifetime
	sIdle := in.Upstream.IdleTimeout

	m := UpstreamModel{
		Upstream:       in.Upstream.Name,
		GatewayIdle:    gIdle,
		GatewayMaxLife: gLife,
		ServerIdle:     sIdle,
		Signal:         in.Upstream.Signal,
		MeanGap:        meanGap(in.Traffic),
	}

	// The effective silent cut is the shortest idle timeout that kills the
	// conn without the gateway being told. Advertised-close profiles move the
	// failure out of the "silent" class (the gateway reads the directive and
	// retires the conn), which is modelled as a large effective cut.
	cut := sIdle
	cause := "upstream-idle-timeout"
	if in.Upstream.Middlebox != nil && in.Upstream.Middlebox.DropIdle > 0 {
		m.MiddleboxDrop = in.Upstream.Middlebox.DropIdle
		if in.Upstream.Middlebox.DropIdle < cut {
			cut = in.Upstream.Middlebox.DropIdle
			cause = "middlebox-idle-drop"
		}
	}
	if in.Upstream.Signal == config.SignalConnClose {
		// The client learns from Connection: close; the conn is not reused.
		m.Notes = append(m.Notes, "server advertises Connection: close: gateway retires the conn, silent collisions ~0")
		cut = time.Duration(math.MaxInt64)
		cause = "advertised-close (no silent cut)"
	}
	m.EffectiveCut = cut
	m.EffectiveCause = cause

	// Offered idle-gap distribution: exponential around the mean, with a
	// heavy tail for bursty/long-idle patterns (modeled as a mixture).
	mean := m.MeanGap.Seconds()
	m.GapP90 = time.Duration(mean * math.Log(10) * float64(time.Second))
	if in.Traffic.Pattern == config.PatternBursty || in.Traffic.Pattern == config.PatternLongIdle {
		m.GapP90 = in.Traffic.IdleGap // the long quiet tail dominates
	}

	// P(next reuse happens after the conn was already silently killed).
	// Deterministic gapped traffic: every reuse after the first sits idle for
	// exactly IdleGap, so the collision probability is 0 or ~1 by construction.
	var pBeyond float64
	if in.Traffic.Pattern == config.PatternGapped && cut < time.Duration(math.MaxInt64) {
		if in.Traffic.IdleGap >= cut {
			pBeyond = 0.98 // near-certain; 2% allowance for scheduling/reaper races
			m.Notes = append(m.Notes, fmt.Sprintf("deterministic gap %s >= cut %s: every reuse after the first collides",
				in.Traffic.IdleGap, cut))
		} else {
			pBeyond = 0
			m.Notes = append(m.Notes, fmt.Sprintf("deterministic gap %s < cut %s: reuse always happens before the kill",
				in.Traffic.IdleGap, cut))
		}
	} else if cut < time.Duration(math.MaxInt64) {
		// Poisson arrivals with mean gap mu: P(gap > cut) = exp(-cut/mu).
		if mean > 0 {
			pBeyond = math.Exp(-cut.Seconds() / mean)
		}
		if in.Traffic.Pattern == config.PatternLongIdle {
			// The quiet gap is deliberately longer than every timeout: the
			// first request after silence collides with near certainty.
			pBeyond = math.Max(pBeyond, 0.95)
		}
		if in.Traffic.Pattern == config.PatternBursty {
			// Bursts are fine; the post-burst request drives the rate.
			pBeyond = math.Max(pBeyond, 0.5*math.Exp(-cut.Seconds()/maxD(in.Traffic.BurstQuiet).Seconds()))
		}
	}
	m.ProbIdleBeyondCut = pBeyond

	// The gateway's own idle eviction protects it only when G < cut. When
	// G >= cut there is a danger window [cut, G] inside which the conn sits in
	// the pool already dead. Reaper granularity adds a small sweep delay, so
	// even G ~= cut leaks a few; require a margin, not equality.
	const reaperSlack = 10 * time.Millisecond
	if in.Traffic.Pattern == config.PatternGapped {
		// Deterministic: the gateway reaps the conn before reuse whenever its
		// idle timeout (plus sweep slack) is shorter than the fixed gap.
		if gIdle+reaperSlack <= in.Traffic.IdleGap && gIdle < cut {
			m.ProbIdleBeyondCut = 0
			m.DangerWindow = 0
			m.Notes = append(m.Notes, "gateway reaps the idle conn before each fixed-gap reuse -> no collision")
		} else if gIdle >= cut {
			m.DangerWindow = gIdle - cut
		}
	} else if gIdle < cut {
		m.DangerWindow = 0
		// Residual risk only from the async reaper sweep + clock jitter.
		residual := math.Exp(-float64(gIdle+reaperSlack) / float64(mean))
		if gIdle >= time.Duration(math.MaxInt64) {
			residual = 0
		}
		m.ProbIdleBeyondCut = math.Min(pBeyond, residual)
		m.Notes = append(m.Notes, "gateway evicts before the peer cuts: collisions limited to reaper sweep slack")
	} else {
		m.DangerWindow = gIdle - cut
		m.Notes = append(m.Notes, "gateway idle timeout >= peer cut: dead conns wait in the pool and get reused")
	}

	// Max lifetime: conns older than GLife are reaped, capping exposure.
	if gLife > 0 && gLife < cut {
		m.Notes = append(m.Notes, "max lifetime shorter than the cut: it (not idle timeout) bounds stale exposure")
	}

	// Pre-use probe turns nearly all FIN/RST stale reuses into harmless
	// re-dials. It cannot help blackholes: a blackholed socket gives no data,
	// indistinguishable from a healthy idle socket within the probe deadline.
	// (Modeled by the caller via Gateway.PreUseProbe; baseline runs have it off.)
	if in.Gateway.PreUseProbe && in.Upstream.Middlebox == nil {
		m.ProbIdleBeyondCut *= 0.02 // 2% residual: conn dies in the probe->send race
		m.Notes = append(m.Notes, "pre-use probe enabled: FIN/RST stale reuses caught before sending (~98% effective)")
	} else if in.Gateway.PreUseProbe && in.Upstream.Middlebox != nil &&
		in.Upstream.Middlebox.DropStyle == config.CloseBlackhole {
		m.Notes = append(m.Notes, "pre-use probe CANNOT detect blackhole drops (no packet arrives; probe reads silence as healthy)")
	}

	m.ExpectedRequests = in.ExpectedReqs
	// Every reuse beyond the cut is one collision; fresh dials never collide.
	// For deterministic gapped traffic each conn serves exactly one request
	// before being killed and re-dialed, so the first request on every fresh
	// conn is exempt — only the (N-1) reuses are collision candidates.
	collisionCandidates := float64(in.ExpectedReqs)
	if in.Traffic.Pattern == config.PatternGapped && collisionCandidates > 1 {
		collisionCandidates = collisionCandidates - 1
	}
	m.PredStaleCount = int64(math.Round(collisionCandidates * m.ProbIdleBeyondCut))
	if in.ExpectedReqs > 0 {
		m.PredErrorRate = float64(m.PredStaleCount) / float64(in.ExpectedReqs)
	} else {
		m.PredErrorRate = m.ProbIdleBeyondCut
	}

	switch {
	case m.PredErrorRate >= 0.30:
		m.RiskLevel = "high"
	case m.PredErrorRate >= 0.02:
		m.RiskLevel = "medium"
	case m.PredErrorRate >= 0.002:
		m.RiskLevel = "low"
	default:
		m.RiskLevel = "negligible"
	}
	return m
}

func meanGap(tc config.TrafficConfig) time.Duration {
	switch tc.Pattern {
	case config.PatternLongIdle, config.PatternGapped:
		return tc.IdleGap
	case config.PatternBursty:
		return tc.BurstQuiet
	default:
		if tc.RateRPS <= 0 {
			return 0
		}
		return time.Duration(float64(time.Second) / tc.RateRPS)
	}
}

func maxD(d time.Duration) time.Duration {
	if d <= 0 {
		return time.Second
	}
	return d
}
