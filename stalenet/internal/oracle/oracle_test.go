package oracle_test

import (
	"testing"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/oracle"
)

func gw(idle time.Duration, probe bool) config.GatewayConfig {
	return config.GatewayConfig{
		PoolIdleTimeout: idle, PoolMaxLifetime: time.Hour,
		PoolMaxIdlePerUp: 8, RequestTimeout: time.Second, PreUseProbe: probe,
	}
}

// A gapped upstream whose fixed idle gap crosses the server cut while the
// gateway keeps conns too long must be predicted as near-certain collision.
func TestPredictGappedCollision(t *testing.T) {
	in := oracle.Input{
		Upstream: config.UpstreamConfig{
			Name: "py", IdleTimeout: 10 * time.Second,
			CloseStyle: config.CloseRST, Signal: config.SignalNone,
		},
		Traffic:      config.TrafficConfig{Pattern: config.PatternGapped, IdleGap: 13 * time.Second},
		Gateway:      gw(60*time.Second, false),
		ExpectedReqs: 100,
	}
	m := oracle.Predict(in)
	if m.ProbIdleBeyondCut < 0.9 {
		t.Errorf("gapped gap>cut with long gateway idle: expected ~certain collision, got %.3f", m.ProbIdleBeyondCut)
	}
	if m.RiskLevel != "high" {
		t.Errorf("expected high risk, got %s", m.RiskLevel)
	}
	// First request rides a fresh conn; only the remaining reuses collide.
	if m.PredStaleCount != 97 {
		t.Errorf("expected 97 predicted stale of 100 (first request exempt), got %d", m.PredStaleCount)
	}
}

// When the gateway idle timeout is shorter than the fixed gap, the conn is
// reaped before every reuse and the predicted collision rate must be zero.
func TestPredictGappedProtected(t *testing.T) {
	in := oracle.Input{
		Upstream: config.UpstreamConfig{
			Name: "py", IdleTimeout: 10 * time.Second,
			CloseStyle: config.CloseRST, Signal: config.SignalNone,
		},
		Traffic:      config.TrafficConfig{Pattern: config.PatternGapped, IdleGap: 13 * time.Second},
		Gateway:      gw(7*time.Second, true),
		ExpectedReqs: 100,
	}
	m := oracle.Predict(in)
	if m.ProbIdleBeyondCut != 0 {
		t.Errorf("short gateway idle should predict zero collisions, got %.3f", m.ProbIdleBeyondCut)
	}
}

// A gapped gap shorter than the server cut never collides.
func TestPredictGappedGapBelowCut(t *testing.T) {
	in := oracle.Input{
		Upstream: config.UpstreamConfig{
			Name: "go", IdleTimeout: 90 * time.Second,
			CloseStyle: config.CloseFIN, Signal: config.SignalNone,
		},
		Traffic:      config.TrafficConfig{Pattern: config.PatternGapped, IdleGap: 6 * time.Second},
		Gateway:      gw(60*time.Second, false),
		ExpectedReqs: 100,
	}
	m := oracle.Predict(in)
	if m.ProbIdleBeyondCut != 0 {
		t.Errorf("gap below cut should never collide, got %.3f", m.ProbIdleBeyondCut)
	}
}

// Connection: close advertisement removes the silent collision class.
func TestPredictAdvertisedClose(t *testing.T) {
	in := oracle.Input{
		Upstream: config.UpstreamConfig{
			Name: "node", IdleTimeout: 5 * time.Second,
			CloseStyle: config.CloseFIN, Signal: config.SignalConnClose,
		},
		Traffic:      config.TrafficConfig{Pattern: config.PatternGapped, IdleGap: 12 * time.Second},
		Gateway:      gw(60*time.Second, false),
		ExpectedReqs: 100,
	}
	m := oracle.Predict(in)
	if m.ProbIdleBeyondCut != 0 {
		t.Errorf("advertised close should eliminate silent collisions, got %.3f", m.ProbIdleBeyondCut)
	}
}
