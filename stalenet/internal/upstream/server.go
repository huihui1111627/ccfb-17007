// Package upstream implements a real-socket HTTP/1.1 upstream service with a
// configurable idle timeout, close style (FIN/RST) and close signal
// (none / Connection: close / Keep-Alive header). It logs every received
// request and every idle kill into the ground-truth event sink.
package upstream

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
)

// Server is one simulated upstream.
type Server struct {
	cfg   config.UpstreamConfig
	sink  *events.Sink
	ln    net.Listener
	stop  chan struct{}
	wg    sync.WaitGroup
	rng   *rand.Rand
	rngMu sync.Mutex

	ordersMu sync.Mutex
	orders   map[string]int // request id -> times processed (duplicate detection)
	connSeq  int64
}

func New(cfg config.UpstreamConfig, sink *events.Sink) *Server {
	return &Server{
		cfg:    cfg,
		sink:   sink,
		stop:   make(chan struct{}),
		rng:    rand.New(rand.NewSource(time.Now().UnixNano())),
		orders: map[string]int{},
	}
}

// Start binds a real TCP listener on 127.0.0.1 with an ephemeral port.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	s.ln = ln
	s.cfg.ListenAddr = ln.Addr().String()
	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) Stop() {
	close(s.stop)
	_ = s.ln.Close()
	s.wg.Wait()
}

// OrderCount returns how many times a POST order id was processed (>=2 means
// a duplicated non-idempotent write happened).
func (s *Server) OrderCount(orderID string) int {
	s.ordersMu.Lock()
	defer s.ordersMu.Unlock()
	return s.orders[orderID]
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.stop:
				return
			default:
				continue
			}
		}
		s.wg.Add(1)
		go s.connLoop(c)
	}
}

type trackedConn struct {
	c          net.Conn
	br         *bufio.Reader
	bw         *bufio.Writer
	gwConnID   atomic.Value // string
	lastActive atomic.Int64 // unix nano
	busy       atomic.Int32
	closed     atomic.Bool
}

func (s *Server) connLoop(raw net.Conn) {
	defer s.wg.Done()
	defer raw.Close()

	tc := &trackedConn{c: raw, br: bufio.NewReader(raw), bw: bufio.NewWriter(raw)}
	tc.lastActive.Store(time.Now().UnixNano())

	// Idle watchdog: real per-connection timer, independent of the client.
	watchDone := make(chan struct{})
	go s.watchdog(tc, watchDone)
	defer close(watchDone)

	for {
		select {
		case <-s.stop:
			return
		default:
		}
		// A deadline only governs waiting for the next request header; the
		// watchdog is the thing that enforces the idle policy.
		_ = raw.SetReadDeadline(time.Time{})
		req, err := httpReadRequest(tc.br)
		if err != nil {
			if tc.closed.Load() {
				return // watchdog killed it
			}
			if isClosedErr(err) {
				s.emitConnEvent(events.KindConnClosed, tc, "client-gone", err.Error())
			}
			return
		}
		tc.busy.Add(1)
		tc.lastActive.Store(time.Now().UnixNano())

		gwID := req.Header["X-Gw-Conn-Id"]
		if gwID != "" {
			tc.gwConnID.Store(gwID)
		}
		reqID := req.Header["X-Request-Id"]

		s.sink.Emit(events.Event{
			Kind:      events.KindRequestReceived,
			Upstream:  s.cfg.Name,
			GwConnID:  gwID,
			RequestID: reqID,
			Method:    req.Method,
		})

		status, body := s.handle(req, reqID)

		// Build the response manually so we control framing and headers exactly.
		hdr := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n",
			status, statusText(status), len(body))
		hdr += "X-Request-Id: " + reqID + "\r\n"
		hdr += "X-Gw-Conn-Id: " + gwID + "\r\n"
		switch s.cfg.Signal {
		case config.SignalConnClose:
			hdr += "Connection: close\r\n"
		case config.SignalKeepAlive:
			hdr += fmt.Sprintf("Keep-Alive: timeout=%d\r\n", int(s.cfg.IdleTimeout.Seconds()))
			hdr += "Connection: keep-alive\r\n"
		default:
			hdr += "Connection: keep-alive\r\n"
		}
		hdr += "\r\n"
		if _, err := tc.bw.WriteString(hdr); err != nil {
			tc.busy.Add(-1)
			return
		}
		if _, err := tc.bw.Write(body); err != nil {
			tc.busy.Add(-1)
			return
		}
		if err := tc.bw.Flush(); err != nil {
			tc.busy.Add(-1)
			return
		}

		tc.lastActive.Store(time.Now().UnixNano())
		tc.busy.Add(-1)

		if s.cfg.Signal == config.SignalConnClose {
			// Graceful FIN after advertising the close.
			s.emitConnEvent(events.KindConnClosed, tc, "advertised-close", "Connection: close sent")
			_ = raw.Close()
			return
		}
		if req.Header["Connection"] == "close" {
			return
		}
	}
}

// watchdog enforces the upstream idle timeout with the configured kill style.
func (s *Server) watchdog(tc *trackedConn, done chan struct{}) {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-s.stop:
			return
		case now := <-t.C:
			if tc.busy.Load() != 0 || tc.closed.Load() {
				continue
			}
			idle := now.Sub(time.Unix(0, tc.lastActive.Load()))
			if idle >= s.cfg.IdleTimeout {
				tc.closed.Store(true)
				idleMs := idle.Milliseconds()
				gwID, _ := tc.gwConnID.Load().(string)
				style := s.cfg.CloseStyle
				reason := "idle-timeout-fin"
				if style == config.CloseRST {
					if tcp, ok := tc.c.(*net.TCPConn); ok {
						_ = tcp.SetLinger(0) // RST instead of FIN
					}
					reason = "idle-timeout-rst"
				}
				_ = tc.c.Close()
				s.sink.Emit(events.Event{
					Kind:     events.KindUpstreamIdleCls,
					Upstream: s.cfg.Name,
					GwConnID: gwID,
					PeerKey:  tc.c.RemoteAddr().String(),
					IdleMs:   idleMs,
					Reason:   reason,
					Detail:   fmt.Sprintf("idle_timeout=%s style=%s", s.cfg.IdleTimeout, style),
				})
				return
			}
		}
	}
}

func (s *Server) emitConnEvent(kind events.Kind, tc *trackedConn, reason, detail string) {
	gwID, _ := tc.gwConnID.Load().(string)
	s.sink.Emit(events.Event{
		Kind:     kind,
		Upstream: s.cfg.Name,
		GwConnID: gwID,
		PeerKey:  tc.c.RemoteAddr().String(),
		Reason:   reason,
		Detail:   detail,
	})
}

// handle contains the (tiny) business logic and fault injection.
func (s *Server) handle(req *simpleRequest, reqID string) (int, []byte) {
	// Faults: genuine upstream errors, distinct from connection problems.
	s.rngMu.Lock()
	r := s.rng.Float64()
	s.rngMu.Unlock()
	if r < s.cfg.Slow {
		delay := s.cfg.SlowDelay
		if delay == 0 {
			delay = 3 * time.Second
		}
		time.Sleep(delay) // gateway request timeout fires first
	}
	if r >= s.cfg.Slow && r < s.cfg.Slow+s.cfg.Flaky {
		return 500, mustJSON(map[string]any{"ok": false, "error": "injected upstream failure", "requestId": reqID})
	}

	resp := map[string]any{"ok": true, "requestId": reqID, "server": s.cfg.Name, "at": time.Now().Format(time.RFC3339Nano)}
	if req.Method == "POST" && strings.HasPrefix(req.Path, "/order") {
		// The business order id travels in the body and is stable across
		// gateway retries (the gateway's own request id is not the order id).
		// Counting it reveals whether a retry actually re-processed an order
		// the upstream had already handled.
		orderID := orderIDFromBody(req.Body)
		if orderID == "" {
			orderID = reqID
		}
		s.ordersMu.Lock()
		s.orders[orderID]++
		resp["orderId"] = orderID
		resp["orderProcessed"] = s.orders[orderID]
		s.ordersMu.Unlock()
		return 201, mustJSON(resp)
	}
	return 200, mustJSON(resp)
}

// orderIDFromBody extracts {"orderId":"..."} from the small JSON request body.
func orderIDFromBody(body []byte) string {
	var payload struct {
		OrderID string `json:"orderId"`
	}
	if len(body) == 0 {
		return ""
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return ""
	}
	return payload.OrderID
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func statusText(code int) string {
	switch code {
	case 200:
		return "OK"
	case 201:
		return "Created"
	case 500:
		return "Internal Server Error"
	default:
		return "Status"
	}
}

func isClosedErr(err error) bool {
	if err == io.EOF {
		return true
	}
	return strings.Contains(err.Error(), "closed") || strings.Contains(err.Error(), "reset")
}

// ---- minimal HTTP/1.1 request reader (Content-Length bodies only) ----

type simpleRequest struct {
	Method string
	Path   string
	Header map[string]string
	Body   []byte
}

func httpReadRequest(br *bufio.Reader) (*simpleRequest, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	parts := strings.SplitN(line, " ", 3)
	if len(parts) < 2 {
		return nil, fmt.Errorf("malformed request line: %q", line)
	}
	req := &simpleRequest{Method: parts[0], Path: parts[1], Header: map[string]string{}}
	for {
		hline, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hline = strings.TrimRight(hline, "\r\n")
		if hline == "" {
			break
		}
		i := strings.Index(hline, ":")
		if i < 0 {
			continue
		}
		key := strings.TrimSpace(hline[:i])
		val := strings.TrimSpace(hline[i+1:])
		req.Header[httpCanonical(key)] = val
	}
	if cl := req.Header["Content-Length"]; cl != "" && cl != "0" {
		n, err := strconv.Atoi(cl)
		if err != nil {
			return nil, err
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(br, body); err != nil {
			return nil, err
		}
		req.Body = body
	}
	return req, nil
}

// httpCanonical does MIME-style header canonicalization for the small set of
// headers this simulation uses (avoids pulling in net/http's internals).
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
