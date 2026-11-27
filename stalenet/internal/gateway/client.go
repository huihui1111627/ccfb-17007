package gateway

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
)

// Client is the simulated gateway: one Pool per upstream.
type Client struct {
	name       string
	cfg        config.GatewayConfig
	policy     config.ReusePolicy
	sink       *events.Sink
	mu         sync.Mutex
	pools      map[string]*Pool
	reaperStop chan struct{}
	reaperWg   sync.WaitGroup
	reqSeq     atomic.Int64
	probeSet   map[string]bool // per-upstream probe override
}

func NewClient(name string, cfg config.GatewayConfig, policy config.ReusePolicy, sink *events.Sink, probeSet []string) *Client {
	ps := map[string]bool{}
	for _, u := range probeSet {
		ps[u] = true
	}
	return &Client{
		name:       name,
		cfg:        cfg,
		policy:     policy,
		sink:       sink,
		pools:      map[string]*Pool{},
		probeSet:   ps,
		reaperStop: make(chan struct{}),
	}
}

func (c *Client) AddUpstream(name, addr string) {
	p := newPool(c.name, name, addr, c.cfg, c.sink)
	c.mu.Lock()
	c.pools[name] = p
	c.mu.Unlock()
	c.reaperWg.Add(1)
	go func() { defer c.reaperWg.Done(); p.reaper(c.reaperStop) }()
}

func (c *Client) Stop() {
	close(c.reaperStop)
	c.mu.Lock()
	pools := make([]*Pool, 0, len(c.pools))
	for _, p := range c.pools {
		pools = append(pools, p)
	}
	c.mu.Unlock()
	for _, p := range pools {
		p.stop()
	}
	c.reaperWg.Wait()
}

func (c *Client) poolFor(upstream string) *Pool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pools[upstream]
}

// Snapshot returns the pool counters for one upstream.
func (c *Client) Snapshot(upstream string) (PoolSnapshot, bool) {
	p := c.poolFor(upstream)
	if p == nil {
		return PoolSnapshot{}, false
	}
	return p.snapshot(), true
}

// Request is an outbound HTTP request.
type Request struct {
	Upstream string
	Method   string
	Path     string
	Body     []byte
	OrderID  string // stable business order id; survives retries for duplicate tracking
}

// Outcome is everything the gateway observed about one request attempt chain.
type Outcome struct {
	RequestID          string
	Upstream           string
	Method             string
	StatusCode         int
	Attempts           int
	ErrClass           string // classifier label (gateway-visible evidence only)
	ErrEvidence        []string
	FinalError         string
	IdleMsAtUse        int64 // idle time of the conn used by the first attempt
	ConnAgeMs          int64
	ReusedConn         bool
	TotalLatencyMs     int64
	GwConnID           string
	PeerKey            string // remote TCP address of the conn used by the first attempt
	RetryDuplicateRisk bool   // POST retried without proof of non-receipt
	// FirstAttemptClass is the transport classification of attempt #1 even
	// when a later retry succeeded. It exposes collisions that retry would
	// otherwise hide from the final outcome.
	FirstAttemptClass string
	FirstAttemptErr   string
	OrderID           string // business order id carried on POST /order
}

// Do executes a request, applying the configured retry policy.
func (c *Client) Do(req Request) *Outcome {
	reqID := fmt.Sprintf("r%d", c.reqSeq.Add(1))
	start := time.Now()
	out := &Outcome{RequestID: reqID, Upstream: req.Upstream, Method: req.Method, OrderID: req.OrderID}

	const maxAttempts = 3
	var postRetriedNaively bool
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		att := c.doOnce(req, reqID, attempt)
		out.Attempts = attempt
		if att.connID != "" && attempt == 1 {
			out.GwConnID = att.connID
			out.PeerKey = att.peerKey
			out.IdleMsAtUse = att.idleMs
			out.ConnAgeMs = att.ageMs
			out.ReusedConn = att.reused
		}
		if att.statusCode > 0 && att.err == nil {
			out.StatusCode = att.statusCode
			if att.statusCode >= 500 {
				out.ErrClass = ClassRealUpstream
				out.ErrEvidence = att.evidence
			} else {
				out.ErrClass = ClassOK
			}
			break
		}
		// Transport-level failure: classify from gateway-visible evidence.
		label, evidence := Classify(att)
		out.ErrClass = label
		out.ErrEvidence = evidence
		out.FinalError = att.err.Error()
		if attempt == 1 {
			out.FirstAttemptClass = label
			out.FirstAttemptErr = att.err.Error()
		}

		retry, safe := c.shouldRetry(req, att, label, attempt, maxAttempts)
		if !retry {
			if !safe && req.Method == "POST" {
				postRetriedNaively = true
			}
			break
		}
		if req.Method == "POST" && !safe {
			postRetriedNaively = true
		}
		c.sink.Emit(events.Event{Kind: events.KindRetry, Upstream: req.Upstream, RequestID: reqID,
			Method: req.Method, Detail: fmt.Sprintf("attempt=%d class=%s safe=%v", attempt, label, safe)})
	}
	out.TotalLatencyMs = time.Since(start).Milliseconds()
	out.RetryDuplicateRisk = postRetriedNaively
	return out
}

type attemptResult struct {
	attempt    int
	connID     string
	peerKey    string
	idleMs     int64
	ageMs      int64
	reused     bool
	statusCode int
	err        error
	evidence   []string
	wroteOK    bool // full request write succeeded
	gotAnyByte bool // any response byte was read
	isTimeout  bool
	resetEOF   bool
}

func (c *Client) doOnce(req Request, reqID string, attempt int) attemptResult {
	p := c.poolFor(req.Upstream)
	probe := c.cfg.PreUseProbe || c.probeSet[req.Upstream]
	pc, reused, err := p.get(probe)
	res := attemptResult{attempt: attempt, reused: reused}
	if err != nil {
		res.err = fmt.Errorf("dial: %w", err)
		res.evidence = append(res.evidence, "no connection could be established: "+err.Error())
		return res
	}
	res.connID = pc.id
	res.peerKey = pc.PeerKey()
	now := time.Now()
	res.idleMs = pc.idle(now).Milliseconds()
	res.ageMs = pc.age(now).Milliseconds()

	// Per-request deadline covers write + read.
	deadline := now.Add(c.cfg.RequestTimeout)
	_ = pc.c.SetDeadline(deadline)
	defer pc.c.SetDeadline(time.Time{})

	// Serialise the request manually (Content-Length only).
	var sb strings.Builder
	cl := len(req.Body)
	sb.WriteString(fmt.Sprintf("%s %s HTTP/1.1\r\n", req.Method, req.Path))
	sb.WriteString("Host: " + req.Upstream + "\r\n")
	sb.WriteString("X-Request-Id: " + reqID + "\r\n")
	sb.WriteString("X-Gw-Conn-Id: " + pc.id + "\r\n")
	sb.WriteString("Content-Length: " + strconv.Itoa(cl) + "\r\n")
	sb.WriteString("Connection: keep-alive\r\n\r\n")

	c.sink.Emit(events.Event{Kind: events.KindRequestSent, Upstream: req.Upstream, GwConnID: pc.id,
		PeerKey: pc.PeerKey(), RequestID: reqID, Method: req.Method, IdleMs: res.idleMs, AgeMs: res.ageMs})

	if _, err := pc.bw.WriteString(sb.String()); err != nil {
		res.err = fmt.Errorf("write header: %w", err)
		p.put(pc, false, "write-error")
		annotateNetErr(&res, err)
		return res
	}
	if cl > 0 {
		if _, err := pc.bw.Write(req.Body); err != nil {
			res.err = fmt.Errorf("write body: %w", err)
			p.put(pc, false, "write-error")
			annotateNetErr(&res, err)
			return res
		}
	}
	if err := pc.bw.Flush(); err != nil {
		res.err = fmt.Errorf("flush: %w", err)
		p.put(pc, false, "write-error")
		annotateNetErr(&res, err)
		return res
	}
	res.wroteOK = true

	// Read the response.
	status, headers, body, err := readResponse(pc.br)
	if err != nil {
		res.err = err
		annotateNetErr(&res, err)
		// A conn that failed mid-response is never reusable.
		p.put(pc, false, "read-error")
		return res
	}
	res.gotAnyByte = true
	res.statusCode = status
	res.evidence = append(res.evidence, fmt.Sprintf("HTTP %d response fully received", status))

	// Honour server-advertised connection directives.
	reusable := true
	if strings.EqualFold(headers["Connection"], "close") {
		reusable = false
		res.evidence = append(res.evidence, "server sent Connection: close")
	}
	if ka := headers["Keep-Alive"]; ka != "" {
		res.evidence = append(res.evidence, "server advertised Keep-Alive: "+ka)
	}
	_ = body
	p.put(pc, reusable, map[bool]string{true: "returned-idle", false: "server-closed"}[reusable])
	return res
}

// shouldRetry returns (retry?, safe?). safe=false means the retry can
// duplicate a request the upstream may already have processed.
func (c *Client) shouldRetry(req Request, att attemptResult, label string, attempt, maxAttempts int) (bool, bool) {
	if c.policy == config.RetryOff || attempt >= maxAttempts {
		return false, true
	}
	idempotent := req.Method == "GET" || req.Method == "HEAD"
	switch c.policy {
	case config.RetryNaive:
		// Naive: retry everything on transport errors; "safe" flag only
		// records whether the gateway had evidence to justify it.
		safe := idempotent || label == ClassStaleReuse
		return true, safe
	case config.RetrySafeOnly:
		if idempotent {
			return true, true
		}
		// POST: only when we can prove the request never reached the upstream
		// — i.e. it died on a conn already known closed, before a full write,
		// or a pre-send reset/EOF with zero response bytes.
		if label == ClassStaleReuse && !att.wroteOK && !att.gotAnyByte {
			return true, true
		}
		return false, true
	default:
		return false, true
	}
}

func annotateNetErr(res *attemptResult, err error) {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		res.isTimeout = true
		res.evidence = append(res.evidence, "socket deadline exceeded (i/o timeout)")
		return
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		res.resetEOF = true
		res.evidence = append(res.evidence, "EOF on read (peer sent FIN)")
		return
	}
	msg := err.Error()
	if strings.Contains(msg, "reset") || strings.Contains(msg, "broken pipe") {
		res.resetEOF = true
		res.evidence = append(res.evidence, "connection reset / broken pipe from peer")
		return
	}
	res.evidence = append(res.evidence, "socket error: "+msg)
}

// ---- minimal HTTP/1.1 response reader ----

func readResponse(br *bufio.Reader) (status int, headers map[string]string, body []byte, err error) {
	headers = map[string]string{}
	line, err := br.ReadString('\n')
	if err != nil {
		return 0, nil, nil, err
	}
	parts := strings.SplitN(strings.TrimRight(line, "\r\n"), " ", 3)
	if len(parts) < 2 {
		return 0, nil, nil, fmt.Errorf("malformed status line: %q", line)
	}
	status, err = strconv.Atoi(parts[1])
	if err != nil {
		return 0, nil, nil, err
	}
	for {
		h, err := br.ReadString('\n')
		if err != nil {
			return 0, nil, nil, err
		}
		h = strings.TrimRight(h, "\r\n")
		if h == "" {
			break
		}
		i := strings.Index(h, ":")
		if i < 0 {
			continue
		}
		headers[httpCanonical(strings.TrimSpace(h[:i]))] = strings.TrimSpace(h[i+1:])
	}
	cl, _ := strconv.Atoi(headers["Content-Length"])
	if cl > 0 {
		body = make([]byte, cl)
		if _, err := io.ReadFull(br, body); err != nil {
			return status, headers, nil, err
		}
	}
	return status, headers, body, nil
}

func httpCanonical(h string) string {
	parts := strings.Split(h, "-")
	for i, p := range parts {
		if p == "" {
			continue
		}
		parts[i] = strings.ToUpper(p[:1]) + strings.ToLower(p[1:])
	}
	return strings.Join(parts, "-")
}

// ensure bufio/bytes stay referenced for future chunked support
var _ = bufio.NewReader
var _ = bytes.NewBuffer
