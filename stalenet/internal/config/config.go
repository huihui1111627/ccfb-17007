// Package config defines the simulation topology: upstreams, the silent
// middlebox in front of some of them, gateway pool policy and traffic shape.
package config

import "time"

// CloseStyle describes how an upstream terminates an idle connection.
type CloseStyle string

const (
	CloseFIN       CloseStyle = "fin"       // graceful FIN, gateway gets EOF on next read
	CloseRST       CloseStyle = "rst"       // SO_LINGER=0 reset, gateway gets ECONNRESET
	CloseBlackhole CloseStyle = "blackhole" // no packet at all (upstream side too); used by middlebox
)

// CloseSignal controls whether the upstream warns the client that a
// connection is about to / has been asked to close.
type CloseSignal string

const (
	SignalNone      CloseSignal = "none"       // hard idle timeout, no warning
	SignalConnClose CloseSignal = "conn-close" // last response carries "Connection: close"
	SignalKeepAlive CloseSignal = "keep-alive" // response carries Keep-Alive: timeout=N (nginx style)
)

// RuntimeProfile gives a language/server default idle timeout and close style.
type RuntimeProfile struct {
	Name        string
	IdleTimeout time.Duration
	CloseStyle  CloseStyle
	Signal      CloseSignal
}

// DefaultProfiles mirrors well-known real-world defaults (order-of-magnitude
// realistic; exact defaults vary by version).
func DefaultProfiles() []RuntimeProfile {
	return []RuntimeProfile{
		{Name: "go", IdleTimeout: 90 * time.Second, CloseStyle: CloseFIN, Signal: SignalNone},
		{Name: "nginx", IdleTimeout: 60 * time.Second, CloseStyle: CloseFIN, Signal: SignalKeepAlive},
		{Name: "node", IdleTimeout: 5 * time.Second, CloseStyle: CloseFIN, Signal: SignalConnClose},
		{Name: "python-requests", IdleTimeout: 10 * time.Second, CloseStyle: CloseRST, Signal: SignalNone},
		{Name: "java-jetty", IdleTimeout: 30 * time.Second, CloseStyle: CloseFIN, Signal: SignalNone},
		{Name: "apache", IdleTimeout: 5 * time.Second, CloseStyle: CloseRST, Signal: SignalConnClose},
	}
}

// UpstreamConfig describes one simulated upstream service.
type UpstreamConfig struct {
	Name        string
	Profile     string
	ListenAddr  string        // actual listener address (filled at runtime)
	IdleTimeout time.Duration // server-side idle timeout
	CloseStyle  CloseStyle
	Signal      CloseSignal
	// Middlebox, when non-nil, routes all gateway traffic through a silent
	// proxy that drops idle connections after DropIdle.
	Middlebox *MiddleboxConfig
	// Flaky: probability per request of returning a genuine HTTP 500.
	Flaky float64
	// Slow: probability per request of sleeping beyond the gateway timeout.
	Slow float64
	// SlowDelay overrides the default slow delay.
	SlowDelay time.Duration
}

// MiddleboxConfig is the silent appliance between gateway and upstream.
type MiddleboxConfig struct {
	DropIdle time.Duration
	// DropStyle: RST sends a reset on both legs; blackhole stops forwarding
	// without any packet toward the gateway (gateway sees a timeout).
	DropStyle CloseStyle
}

// GatewayConfig is the client-side connection pool policy.
type GatewayConfig struct {
	PoolIdleTimeout  time.Duration // idle connections older than this are evicted
	PoolMaxLifetime  time.Duration // hard cap on connection age
	PoolMaxIdlePerUp int           // idle list cap
	DialTimeout      time.Duration
	RequestTimeout   time.Duration // per-request read/write budget
	PreUseProbe      bool          // peek(1 byte, tiny deadline) before reuse
	TCPKeepAlive     time.Duration // 0 = disabled
	TCPKeepAliveInt  time.Duration // probe interval when enabled
}

// ReusePolicy decides retry behaviour.
type ReusePolicy string

const (
	RetrySafeOnly ReusePolicy = "safe-only" // retry idempotent methods + POST only when upstream receipt disproven
	RetryNaive    ReusePolicy = "naive"     // retry every request regardless of method/evidence
	RetryOff      ReusePolicy = "off"
)

// TrafficPattern defines how requests arrive at one upstream.
type TrafficPattern string

const (
	PatternBusy     TrafficPattern = "busy"      // steady high rate, short idle gaps
	PatternNormal   TrafficPattern = "normal"    // moderate rate, exponential gaps
	PatternSparse   TrafficPattern = "sparse"    // low rate, gaps around the idle timeout
	PatternBursty   TrafficPattern = "bursty"    // bursts then long silence
	PatternLongIdle TrafficPattern = "long-idle" // minutes of silence, then one request
	PatternGapped   TrafficPattern = "gapped"    // deterministic fixed IdleGap: reliably crosses timeouts
)

// TrafficConfig per upstream.
type TrafficConfig struct {
	Pattern      TrafficPattern
	RateRPS      float64       // mean requests per second (busy/normal/sparse)
	IdleGap      time.Duration // representative inter-request gap (sparse/long-idle)
	BurstSize    int           // bursty
	BurstQuiet   time.Duration // bursty silence between bursts
	PostFraction float64       // fraction of requests that are non-idempotent POST
}

// PhaseConfig is one experiment run.
type PhaseConfig struct {
	Name      string
	Duration  time.Duration
	Gateway   GatewayConfig
	Reuse     ReusePolicy
	Upstreams []UpstreamConfig
	Traffic   map[string]TrafficConfig
	// ProbeOverrideUpstreams: when non-empty, only these get PreUseProbe even
	// if Gateway.PreUseProbe is false (used for the probe-only experiment).
	ProbeOverrideUpstreams []string
}

// Topology bundles everything the simulator needs.
type Topology struct {
	Phases   []PhaseConfig
	HTTPAddr string // dashboard/API listen address
}
