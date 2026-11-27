// Package attrib reconciles what the gateway *thought* happened with the
// ground truth recorded by upstreams and the middlebox. Every request outcome
// gets an authoritative label, and the two label sets are compared to produce
// a confusion matrix and per-error evidence dossiers.
package attrib

import (
	"fmt"
	"sort"
	"time"

	"stalenet/internal/events"
	"stalenet/internal/gateway"
)

// Verdict is the per-request ground-truth adjudication.
type Verdict struct {
	RequestID          string `json:"requestId"`
	Upstream           string `json:"upstream"`
	Method             string `json:"method"`
	GwLabel            string `json:"gwLabel"`
	TruthLabel         string `json:"truthLabel"`
	Match              bool   `json:"match"`
	GwConnID           string `json:"gwConnId"`
	IdleMsAtUse        int64  `json:"idleMsAtUse"`
	ConnAgeMs          int64  `json:"connAgeMs"`
	Reused             bool   `json:"reused"`
	StatusCode         int    `json:"statusCode"`
	Attempts           int    `json:"attempts"`
	RetrySafe          bool   `json:"retrySafe"`
	RetryActuallySafe  bool   `json:"retryActuallySafe"` // proven against the receipt log
	NaiveDuplicateRisk bool   `json:"naiveDuplicateRisk"`
	// UnderlyingTruth is the ground-truth cause of the FIRST attempt even when
	// a retry made the final outcome a success — the collision still happened.
	UnderlyingTruth  string   `json:"underlyingTruth,omitempty"`
	RecoveredByRetry bool     `json:"recoveredByRetry"`
	TruthEvidence    []string `json:"truthEvidence"`
}

// ConnDeath records how/when a pooled connection actually died.
type ConnDeath struct {
	GwConnID string
	At       time.Time
	IdleMs   int64
	Source   string // upstream-idle / middlebox
	Style    string // fin / rst / blackhole
}

// Report aggregates the comparison for one phase.
type Report struct {
	Phase        string                    `json:"phase"`
	Total        int                       `json:"total"`
	Verdicts     []Verdict                 `json:"verdicts"`
	Confusion    map[string]map[string]int `json:"confusion"` // gw label -> truth label -> count
	TruthCounts  map[string]int            `json:"truthCounts"`
	GwCounts     map[string]int            `json:"gwCounts"`
	OverallMatch float64                   `json:"overallMatch"`
	// retry safety
	PostRetried       int `json:"postRetried"`
	PostRetriedSafe   int `json:"postRetriedSafe"`
	PostRetriedUnsafe int `json:"postRetriedUnsafe"`
	DuplicatedOrders  int `json:"duplicatedOrders"`
	// error-mix counters (final outcome)
	StaleCollisions     int `json:"staleCollisions"`
	BlackholeTimeouts   int `json:"blackholeTimeouts"`
	RealGatewayTimeouts int `json:"realGatewayTimeouts"`
	Real5xx             int `json:"real5xx"`
	// underlying first-attempt collisions, including ones a later retry hid
	UnderlyingStale     int `json:"underlyingStale"`
	UnderlyingBlackhole int `json:"underlyingBlackhole"`
	RecoveredByRetry    int `json:"recoveredByRetry"`
}

// Reconciler holds event-derived indexes for a phase. The primary connection
// identity is the gateway's conn id: it is unique per physical connection
// (the pool's per-upstream monotonic counter) and both the upstream and the
// middlebox echo it from the X-Gw-Conn-Id request header, so it joins events
// correctly whether the gateway dials the server directly or through a box.
// Time ordering disambiguates the rare reuse of an id after a full teardown.
type Reconciler struct {
	deathByID     map[string][]ConnDeath  // gw conn id -> deaths, time order
	receipts      map[string]events.Event // request id -> receipt (any attempt)
	receiptConn   map[string]string       // request id -> gw conn id that actually received it
	receiptOnDead map[string]bool         // request id -> receipt landed on the conn that then died
	sentAt        map[string]time.Time    // request id -> when the gateway sent it
}

// NewReconciler indexes the phase's ground-truth events.
func NewReconciler(evs []events.Event) *Reconciler {
	r := &Reconciler{
		deathByID:     map[string][]ConnDeath{},
		receipts:      map[string]events.Event{},
		receiptConn:   map[string]string{},
		receiptOnDead: map[string]bool{},
		sentAt:        map[string]time.Time{},
	}
	// First pass: which conn ids ever died.
	diedConn := map[string]bool{}
	for _, e := range evs {
		if e.Kind == events.KindUpstreamIdleCls || e.Kind == events.KindMiddleboxDrop {
			if e.GwConnID != "" {
				diedConn[e.GwConnID] = true
			}
		}
	}
	for _, e := range evs {
		switch e.Kind {
		case events.KindRequestSent:
			r.sentAt[e.RequestID] = e.At
		case events.KindRequestReceived:
			r.receipts[e.RequestID] = e
			r.receiptConn[e.RequestID] = e.GwConnID
			if diedConn[e.GwConnID] {
				r.receiptOnDead[e.RequestID] = true
			}
		case events.KindUpstreamIdleCls, events.KindMiddleboxDrop:
			style := "fin"
			source := "upstream-idle"
			if e.Kind == events.KindMiddleboxDrop {
				source = "middlebox"
				if e.Reason == "middlebox-blackhole" {
					style = "blackhole"
				} else {
					style = "rst"
				}
			} else if e.Reason == "idle-timeout-rst" {
				style = "rst"
			}
			if e.GwConnID == "" {
				continue
			}
			d := ConnDeath{GwConnID: e.GwConnID, At: e.At, IdleMs: e.IdleMs, Source: source, Style: style}
			r.deathByID[e.GwConnID] = append(r.deathByID[e.GwConnID], d)
		}
	}
	return r
}

// lookupDeath finds the death of the conn the request rode on, restricted to
// deaths already in effect at the send time (the latest such death wins, so a
// middlebox drop and a later upstream close on the same id do not alias).
func (r *Reconciler) lookupDeath(o *gateway.Outcome) (ConnDeath, bool) {
	ds, ok := r.deathByID[o.GwConnID]
	if !ok {
		return ConnDeath{}, false
	}
	sendTime, hasSend := r.sentAt[o.RequestID]
	var found ConnDeath
	any := false
	for _, d := range ds {
		if hasSend && d.At.After(sendTime) {
			continue
		}
		if !any || d.At.After(found.At) {
			found, any = d, true
		}
	}
	return found, any
}

// Adjudicate labels one gateway outcome using the full ground truth.
func (r *Reconciler) Adjudicate(o *gateway.Outcome, orderCount func(upstream, orderID string) int) Verdict {
	v := Verdict{
		RequestID: o.RequestID, Upstream: o.Upstream, Method: o.Method,
		GwLabel: o.ErrClass, GwConnID: o.GwConnID, IdleMsAtUse: o.IdleMsAtUse,
		ConnAgeMs: o.ConnAgeMs, Reused: o.ReusedConn, StatusCode: o.StatusCode,
		Attempts: o.Attempts, NaiveDuplicateRisk: o.RetryDuplicateRisk,
	}
	_, received := r.receipts[o.RequestID]
	receiptOnDeadConn := r.receiptOnDead[o.RequestID]
	death, died := r.lookupDeath(o)
	sendTime, hasSend := r.sentAt[o.RequestID]
	diedBeforeSend := died && hasSend && !death.At.After(sendTime)

	switch {
	case o.ErrClass == gateway.ClassOK:
		v.TruthLabel = string(events.GTSuccess)
		v.TruthEvidence = []string{"gateway received a complete success response"}
	case o.ErrClass == gateway.ClassRealUpstream:
		v.TruthLabel = string(events.GTUpstream5xx)
		v.TruthEvidence = []string{fmt.Sprintf("upstream returned HTTP %d — a real application error, not a connection problem", o.StatusCode)}
	case o.ErrClass == gateway.ClassDialFailure:
		v.TruthLabel = string(events.GTDialFailure)
		v.TruthEvidence = []string{"TCP dial failed before any pooled conn existed"}
	default:
		switch {
		case died && death.Style == "blackhole" && !received:
			v.TruthLabel = string(events.GTBlackholeTimeout)
			v.TruthEvidence = []string{
				fmt.Sprintf("middlebox blackholed conn %s after %dms idle", o.GwConnID, death.IdleMs),
				"no request_received event exists upstream: request never arrived",
				"the gateway's request timeout fired while waiting on the still-open, silent socket",
			}
		case diedBeforeSend && !received:
			v.TruthLabel = string(events.GTStaleReuse)
			v.TruthEvidence = []string{
				fmt.Sprintf("%s killed conn %s after %dms idle, before the gateway sent on it",
					death.Source, o.GwConnID, death.IdleMs),
				"no request_received event exists upstream: the request never reached the service",
				fmt.Sprintf("the conn had sat idle for %dms when the gateway picked it up", o.IdleMsAtUse),
			}
		case died && receiptOnDeadConn:
			v.TruthLabel = string(events.GTStaleSuspect)
			v.TruthEvidence = []string{
				"the request reached the upstream ON the conn that then died — ambiguous replay window",
				fmt.Sprintf("receipt gwConnId=%s matches the dead conn; a retry could re-process it", r.receiptConn[o.RequestID]),
			}
		case o.ErrClass == gateway.ClassTimeoutSuspect && received:
			v.TruthLabel = string(events.GTGatewayTimeout)
			v.TruthEvidence = []string{
				"request_received exists and no silent drop was logged: the upstream was processing",
				"the gateway deadline was shorter than the real processing time",
			}
		default:
			v.TruthLabel = string(events.GTOther)
			v.TruthEvidence = []string{"no matching death event and no receipt; unclassified"}
		}
	}

	// The first attempt may have hit a dead/blackholed conn even though a
	// retry then succeeded. Re-derive the underlying cause from the conn's
	// death and whether a receipt landed on that dead conn.
	if o.FirstAttemptClass != "" {
		switch {
		case died && death.Style == "blackhole" && !received:
			v.UnderlyingTruth = string(events.GTBlackholeTimeout)
		case died && receiptOnDeadConn:
			v.UnderlyingTruth = string(events.GTStaleSuspect)
		case died && !received:
			v.UnderlyingTruth = string(events.GTStaleReuse)
		}
		if v.UnderlyingTruth != "" && v.TruthLabel == string(events.GTSuccess) {
			v.RecoveredByRetry = true
		}
	}

	v.Match = labelsAgree(v.GwLabel, v.TruthLabel)

	retrySafe, _ := gateway.ClassifyRetrySafety(v.GwLabel, v.Method)
	v.RetrySafe = retrySafe
	// Ground truth for a POST retry: it is actually safe only when no receipt
	// landed on the dead first-attempt conn. A receipt anywhere (including the
	// retry conn) means the order was processed at least once.
	v.RetryActuallySafe = !receiptOnDeadConn
	if o.Attempts > 1 && v.Method == "POST" && o.OrderID != "" {
		if cnt := orderCount(o.Upstream, o.OrderID); cnt >= 2 {
			v.TruthEvidence = append(v.TruthEvidence, fmt.Sprintf("UPSTREAM PROCESSED ORDER %s %d TIMES — duplicate write materialized", o.OrderID, cnt))
		}
	}
	return v
}

// labelsAgree maps the gateway's evidence-based labels onto truth labels.
func labelsAgree(gw, truth string) bool {
	switch truth {
	case string(events.GTSuccess):
		return gw == gateway.ClassOK
	case string(events.GTUpstream5xx):
		return gw == gateway.ClassRealUpstream
	case string(events.GTDialFailure):
		return gw == gateway.ClassDialFailure
	case string(events.GTStaleReuse):
		// Both "likely" and "suspect" point at the same real cause.
		return gw == gateway.ClassStaleReuse || gw == gateway.ClassStaleSuspect
	case string(events.GTStaleSuspect):
		return gw == gateway.ClassStaleSuspect
	case string(events.GTBlackholeTimeout), string(events.GTGatewayTimeout):
		// The gateway honestly emits one ambiguous label for both causes.
		return gw == gateway.ClassTimeoutSuspect
	default:
		return false
	}
}

// BuildReport runs adjudication over all outcomes and aggregates.
func BuildReport(phase string, evs []events.Event, outcomes []*gateway.Outcome, orderCount func(string, string) int) *Report {
	rec := NewReconciler(evs)
	rep := &Report{Phase: phase, Confusion: map[string]map[string]int{}, TruthCounts: map[string]int{}, GwCounts: map[string]int{}}
	matches := 0
	for _, o := range outcomes {
		v := rec.Adjudicate(o, orderCount)
		rep.Verdicts = append(rep.Verdicts, v)
		rep.TruthCounts[v.TruthLabel]++
		rep.GwCounts[v.GwLabel]++
		if rep.Confusion[v.GwLabel] == nil {
			rep.Confusion[v.GwLabel] = map[string]int{}
		}
		rep.Confusion[v.GwLabel][v.TruthLabel]++
		if v.Match {
			matches++
		}
		switch v.TruthLabel {
		case string(events.GTStaleReuse), string(events.GTStaleSuspect):
			rep.StaleCollisions++
		case string(events.GTBlackholeTimeout):
			rep.BlackholeTimeouts++
		case string(events.GTGatewayTimeout):
			rep.RealGatewayTimeouts++
		case string(events.GTUpstream5xx):
			rep.Real5xx++
		}
		// Count first-attempt collisions regardless of the final outcome.
		switch v.UnderlyingTruth {
		case string(events.GTStaleReuse), string(events.GTStaleSuspect):
			rep.UnderlyingStale++
		case string(events.GTBlackholeTimeout):
			rep.UnderlyingBlackhole++
		}
		if v.RecoveredByRetry {
			rep.RecoveredByRetry++
		}
		if v.Method == "POST" && v.Attempts > 1 && o.OrderID != "" {
			rep.PostRetried++
			if v.RetryActuallySafe {
				rep.PostRetriedSafe++
			} else {
				rep.PostRetriedUnsafe++
			}
			if cnt := orderCount(v.Upstream, o.OrderID); cnt >= 2 {
				rep.DuplicatedOrders++
			}
		}
	}
	rep.Total = len(outcomes)
	if rep.Total > 0 {
		rep.OverallMatch = float64(matches) / float64(rep.Total)
	}
	sort.Slice(rep.Verdicts, func(i, j int) bool { return rep.Verdicts[i].RequestID < rep.Verdicts[j].RequestID })
	return rep
}
