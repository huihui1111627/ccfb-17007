// Package recommend turns the measured topology into concrete gateway-side
// configuration advice per upstream, with the reasoning and expected impact.
package recommend

import (
	"fmt"
	"time"

	"stalenet/internal/config"
)

// Advice for one upstream.
type Advice struct {
	Upstream        string        `json:"upstream"`
	CurrentGateway  time.Duration `json:"currentGatewayIdle"`
	EffectiveCut    time.Duration `json:"effectiveCut"`
	CutCause        string        `json:"cutCause"`
	RecommendedIdle time.Duration `json:"recommendedIdle"`
	IdleMarginPct   float64       `json:"recommendedIdlePctOfCut"`
	UseProbe        bool          `json:"probe"`
	ProbeNote       string        `json:"probeNote"`
	KeepAlive       time.Duration `json:"keepAlive"` // 0 = off
	KeepAliveNote   string        `json:"keepAliveNote"`
	MaxLifetime     time.Duration `json:"maxLifetime"`
	Rationale       []string      `json:"rationale"`
	ExpectedEffect  string        `json:"expectedEffect"`
}

const marginFraction = 0.75 // gateway idle = 75% of the effective cut

// Build produces advice for every upstream given a baseline gateway config.
func Build(ups []config.UpstreamConfig, baseline config.GatewayConfig) []Advice {
	out := make([]Advice, 0, len(ups))
	for _, u := range ups {
		cut, cause := effectiveCut(u)
		a := Advice{
			Upstream:       u.Name,
			CurrentGateway: baseline.PoolIdleTimeout,
			EffectiveCut:   cut,
			CutCause:       cause,
			MaxLifetime:    baseline.PoolMaxLifetime,
		}

		// Advertised-close needs no idle tuning at all: the client already
		// retires the conn on the directive.
		if u.Signal == config.SignalConnClose {
			a.RecommendedIdle = baseline.PoolIdleTimeout
			a.Rationale = append(a.Rationale,
				"server sends Connection: close; the gateway retires every advertised conn and never reuses a dead one")
			a.ExpectedEffect = "stale errors absent regardless of idle timeout; cost is one fresh TCP handshake per request"
			a.ProbeNote = "pre-use probe unnecessary"
			out = append(out, a)
			continue
		}

		// 1) Idle timeout strictly below the shortest silent cut, with margin
		//    for reaper sweep and clock skew.
		rec := time.Duration(float64(cut) * marginFraction)
		// round down to a clean value
		rec = rec.Truncate(100 * time.Millisecond)
		a.RecommendedIdle = rec
		a.IdleMarginPct = marginFraction * 100
		a.Rationale = append(a.Rationale, fmt.Sprintf(
			"set gateway idle timeout to ~%d%% of the shortest silent cut (%s = %s): %s",
			int(marginFraction*100), cause, cut, rec))

		// 2) Pre-use probe. The idle-timeout margin alone leaves a residual
		//    race: an async reaper sweep and an FIN arriving while a request
		//    is in flight both produce stale_suspect (the upstream DID receive
		//    the bytes). A probe before reuse closes that race for FIN/RST.
		if u.Middlebox != nil && u.Middlebox.DropStyle == config.CloseBlackhole {
			a.UseProbe = true
			a.ProbeNote = "probe catches FIN/RST deaths but CANNOT see blackholes; the short idle timeout is the real blackhole defence"
		} else {
			// Enable for every silently-cut upstream, including pure-FIN ones:
			// it removes the reaper/in-flight race at one cheap short read.
			a.UseProbe = true
			if u.CloseStyle == config.CloseRST {
				a.ProbeNote = "recommended: converts a write/reset on a dead conn into a clean re-dial before any request byte is sent"
			} else {
				a.ProbeNote = "recommended: a short pre-read catches the FIN the reaper can miss during a sweep; eliminates in-flight stale_suspect"
			}
		}

		// 3) TCP keepalive.
		if u.Middlebox != nil {
			// Keepalive must fire well inside the drop window.
			ka := u.Middlebox.DropIdle / 3
			a.KeepAlive = ka
			a.KeepAliveNote = fmt.Sprintf(
				"enable TCP keepalive with interval ~%s (< 1/3 of the %s drop window): traffic on the idle conn stops the appliance from dropping it",
				ka, u.Middlebox.DropIdle)
			if u.Middlebox.DropStyle == config.CloseBlackhole {
				a.KeepAliveNote += "; note: keepalive only helps if the middlebox counts liveness on TCP probes — blackholes that ignore probes still require the shorter idle timeout"
			}
		} else {
			a.KeepAlive = 0
			a.KeepAliveNote = "not needed: no silent middlebox; the application idle timeout is best handled by the gateway idle margin"
		}

		// 4) Max lifetime: keep a sane cap (e.g. 10x idle) to bound memory/FD age.
		a.MaxLifetime = 10 * rec
		if a.MaxLifetime <= 0 {
			a.MaxLifetime = time.Minute
		}

		a.ExpectedEffect = fmt.Sprintf(
			"stale-reuse errors should fall to ~0 (reaper-slack residual only); pool churn rises because idle conns are reaped at %s instead of %s",
			rec, baseline.PoolIdleTimeout)
		out = append(out, a)
	}
	return out
}

func effectiveCut(u config.UpstreamConfig) (time.Duration, string) {
	cut := u.IdleTimeout
	cause := "upstream idle timeout"
	if u.Middlebox != nil && u.Middlebox.DropIdle > 0 && u.Middlebox.DropIdle < cut {
		cut = u.Middlebox.DropIdle
		cause = "middlebox idle drop"
	}
	return cut, cause
}
