// Package events defines the shared event log used by every component. The
// event log is the *ground truth*: servers and the middlebox record exactly
// when and why they closed/dropped each TCP connection, and upstreams record
// every request they actually received. Gateway-side attribution can be
// checked against it event by event.
package events

import (
	"sync"
	"time"
)

// Kind enumerates record types.
type Kind string

const (
	KindConnDialed      Kind = "conn_dialed"       // gateway established (or got from middlebox) a conn
	KindConnClosed      Kind = "conn_closed"       // gateway-side conn finally closed (reason)
	KindUpstreamIdleCls Kind = "upstream_idle_cls" // upstream killed an idle conn
	KindMiddleboxDrop   Kind = "middlebox_drop"    // middlebox silently killed an idle conn
	KindRequestSent     Kind = "request_sent"      // gateway finished writing a request
	KindRequestReceived Kind = "request_received"  // upstream handler began processing
	KindRequestResult   Kind = "request_result"    // gateway observed a terminal result
	KindRetry           Kind = "retry"
)

// GTLabel is the ground-truth outcome of a gateway request, derived from the
// complete event log (not from what the gateway could see).
type GTLabel string

const (
	GTSuccess          GTLabel = "success"
	GTStaleReuse       GTLabel = "stale_reuse"       // request never left the box / never reached upstream; conn already dead
	GTStaleSuspect     GTLabel = "stale_suspect"     // request may have been written before RST; no upstream receipt
	GTBlackholeTimeout GTLabel = "blackhole_timeout" // request sent into a silently dropped conn, timed out; no receipt
	GTGatewayTimeout   GTLabel = "gateway_timeout"   // upstream was alive and processing, gateway deadline hit first
	GTUpstream5xx      GTLabel = "upstream_5xx"      // real upstream application error
	GTDialFailure      GTLabel = "dial_failure"
	GTOther            GTLabel = "other"
)

// Event is one immutable record.
type Event struct {
	Seq       int64     `json:"seq"`
	At        time.Time `json:"at"`
	Kind      Kind      `json:"kind"`
	Upstream  string    `json:"upstream,omitempty"`
	GwConnID  string    `json:"gw_conn_id,omitempty"` // gateway's ID for the pooled conn
	PeerKey   string    `json:"peer_key,omitempty"`   // remote addr:port pair, links gateway conn to server/middlebox conn
	RequestID string    `json:"request_id,omitempty"`
	Method    string    `json:"method,omitempty"`
	IdleMs    int64     `json:"idle_ms,omitempty"` // how long the conn had been idle at this moment
	AgeMs     int64     `json:"age_ms,omitempty"`
	Reason    string    `json:"reason,omitempty"`
	Detail    string    `json:"detail,omitempty"`
	Phase     string    `json:"phase,omitempty"`
}

// Sink is a bounded in-memory append-only log plus live subscribers.
type Sink struct {
	mu          sync.Mutex
	events      []Event
	seq         int64
	subscribers map[int]chan Event
	subSeq      int
	maxEvents   int
}

func NewSink(maxEvents int) *Sink {
	return &Sink{subscribers: map[int]chan Event{}, maxEvents: maxEvents}
}

// Emit appends an event (timestamps are stamped here to keep one clock).
func (s *Sink) Emit(e Event) Event {
	s.mu.Lock()
	s.seq++
	e.Seq = s.seq
	if e.At.IsZero() {
		e.At = time.Now()
	}
	s.events = append(s.events, e)
	if len(s.events) > s.maxEvents {
		s.events = s.events[len(s.events)-s.maxEvents:]
	}
	subs := make([]chan Event, 0, len(s.subscribers))
	for _, ch := range s.subscribers {
		subs = append(subs, ch)
	}
	s.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- e:
		default: // slow subscriber drops live feed; full log remains queryable
		}
	}
	return e
}

// Since returns events with seq greater than afterSeq (for SSE/polling).
func (s *Sink) Since(afterSeq int64) []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Event, 0, 256)
	for _, e := range s.events {
		if e.Seq > afterSeq {
			out = append(out, e)
		}
	}
	return out
}

// All returns a snapshot of the whole log.
func (s *Sink) All() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Event, len(s.events))
	copy(out, s.events)
	return out
}

// Subscribe returns a channel plus a cancel func (live SSE feed).
func (s *Sink) Subscribe() (int, chan Event, func()) {
	ch := make(chan Event, 1024)
	s.mu.Lock()
	s.subSeq++
	id := s.subSeq
	s.subscribers[id] = ch
	s.mu.Unlock()
	return id, ch, func() {
		s.mu.Lock()
		delete(s.subscribers, id)
		s.mu.Unlock()
		close(ch)
	}
}

// LatestSeq returns the current max sequence number.
func (s *Sink) LatestSeq() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}
