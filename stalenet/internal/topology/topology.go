// Package topology builds the concrete fleet: dozens of upstreams spanning
// language/runtime default timeouts, close styles and close signals, some
// behind silent middleboxes, with varied traffic shape.
package topology

import (
	"time"

	"stalenet/internal/config"
)

// Build returns the fleet and per-upstream traffic shape. The same fleet is
// reused across phases; only the gateway policy changes.
func Build() ([]config.UpstreamConfig, map[string]config.TrafficConfig) {
	profiles := map[string]config.RuntimeProfile{}
	for _, p := range config.DefaultProfiles() {
		profiles[p.Name] = p
	}

	var ups []config.UpstreamConfig
	traffic := map[string]config.TrafficConfig{}
	idx := 0

	mk := func(group string, baseProfile string, n int, modify func(*config.UpstreamConfig, *config.TrafficConfig, int)) {
		for i := 0; i < n; i++ {
			idx++
			u := config.UpstreamConfig{Name: name(group, i), Profile: group}
			t := config.TrafficConfig{PostFraction: 0.2}
			modify(&u, &t, i)
			// apply the underlying runtime profile defaults unless overridden
			if p, ok := profiles[baseProfile]; ok {
				if u.IdleTimeout == 0 {
					u.IdleTimeout = p.IdleTimeout
				}
				if u.CloseStyle == "" {
					u.CloseStyle = p.CloseStyle
				}
				if u.Signal == "" {
					u.Signal = p.Signal
				}
			}
			ups = append(ups, u)
			traffic[u.Name] = t
		}
	}

	// Group A: Go servers, 90s idle FIN, no signal. Diverse traffic shapes.
	mk("go", "go", 5, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		switch i {
		case 0:
			t.Pattern, t.RateRPS = config.PatternBusy, 40
		case 1:
			// deterministic 6s gap: far under the 90s cut -> never collides (control)
			t.Pattern, t.IdleGap = config.PatternGapped, 6*time.Second
		case 2:
			t.Pattern, t.RateRPS = config.PatternSparse, 0.05 // mean gap ~20s, under the 90s cut
		case 3:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 20, 100*time.Second
		case 4:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 120*time.Second
		}
	})

	// Group B: nginx, 60s idle FIN, Keep-Alive header advertised.
	mk("nginx", "nginx", 5, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		switch i {
		case 0:
			t.Pattern, t.RateRPS = config.PatternBusy, 30
		case 1:
			t.Pattern, t.RateRPS = config.PatternNormal, 6
		case 2:
			t.Pattern, t.RateRPS = config.PatternSparse, 0.04
		case 3:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 15, 70*time.Second
		case 4:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 90*time.Second
		}
	})

	// Group C: Node.js, 5s idle, Connection: close advertised.
	mk("node", "node", 4, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		switch i {
		case 0:
			t.Pattern, t.RateRPS = config.PatternNormal, 10
		case 1:
			t.Pattern, t.RateRPS = config.PatternSparse, 0.1
		case 2:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 25, 12*time.Second
		case 3:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 30*time.Second
		}
	})

	// Group D: Python, 10s idle, RST, no signal.
	mk("python-requests", "python-requests", 4, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		switch i {
		case 0:
			t.Pattern, t.RateRPS = config.PatternNormal, 12
		case 1:
			// deterministic 13s gap > 10s RST idle: reliably collides.
			t.Pattern, t.IdleGap = config.PatternGapped, 13*time.Second
		case 2:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 20, 14*time.Second
		case 3:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 25*time.Second
		}
	})

	// Group E: Java Jetty, 30s idle, FIN, no signal.
	mk("java-jetty", "java-jetty", 4, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		switch i {
		case 0:
			t.Pattern, t.RateRPS = config.PatternNormal, 8
		case 1:
			// deterministic 38s gap > 30s idle: reliably collides.
			t.Pattern, t.IdleGap = config.PatternGapped, 38*time.Second
		case 2:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 18, 45*time.Second
		case 3:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 60*time.Second
		}
	})

	// Group F: Apache, 5s idle, RST, Connection: close.
	mk("apache", "apache", 4, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		switch i {
		case 0:
			t.Pattern, t.RateRPS = config.PatternNormal, 10
		case 1:
			t.Pattern, t.RateRPS = config.PatternSparse, 0.1
		case 2:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 20, 10*time.Second
		case 3:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 20*time.Second
		}
	})

	// Group G: behind an RST middlebox (8s idle drop). Upstream itself is
	// a well-behaved Go server with a long 90s timeout — the appliance dominates.
	mk("go-mbox-rst", "go", 3, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		u.Middlebox = &config.MiddleboxConfig{DropIdle: 8 * time.Second, DropStyle: config.CloseRST}
		switch i {
		case 0:
			// deterministic 11s gap > 8s RST drop: reliably collides.
			t.Pattern, t.IdleGap = config.PatternGapped, 11*time.Second
		case 1:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 20, 14*time.Second
		case 2:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 30*time.Second
		}
	})

	// Group H: behind a blackhole middlebox (10s silent drop). The nastiest
	// case: no RST/FIN, gateway only finds out via its own timeout.
	mk("go-mbox-blackhole", "go", 3, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		u.Middlebox = &config.MiddleboxConfig{DropIdle: 10 * time.Second, DropStyle: config.CloseBlackhole}
		switch i {
		case 0:
			// deterministic 14s gap > 10s blackhole: reliably vanishes.
			t.Pattern, t.IdleGap = config.PatternGapped, 14*time.Second
		case 1:
			t.Pattern, t.BurstSize, t.BurstQuiet = config.PatternBursty, 15, 16*time.Second
		case 2:
			t.Pattern, t.IdleGap = config.PatternLongIdle, 35*time.Second
		}
	})

	// Group I: flaky/slow services — provide non-connection errors so the
	// classifier has to tell real upstream trouble apart from stale reuse.
	mk("go-flaky", "go", 2, func(u *config.UpstreamConfig, t *config.TrafficConfig, i int) {
		u.Flaky = 0.03
		u.Slow = 0.02
		u.SlowDelay = 4 * time.Second
		t.Pattern, t.RateRPS = config.PatternNormal, 10
	})

	return ups, traffic
}

func name(group string, i int) string {
	return group + "-" + string(rune('a'+i))
}
