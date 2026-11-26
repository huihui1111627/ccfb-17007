// Package upstream 是裸 TCP 实现的 HTTP/1.1 上游服务。
// 每个服务有自己的空闲超时、最长寿命、单连接请求数上限，以及 FIN/RST
// 两种关闭方式；可以在响应里带 Connection: close 告知客户端，也可以一声不吭。
// 所有接受、收请求、关连接的动作都写事件，构成归因用的"真值"。
package upstream

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"staleconnlab/internal/events"
	"staleconnlab/internal/spec"
)

type Server struct {
	spec   spec.UpstreamSpec
	scale  float64
	store  *events.Store
	ln     net.Listener
	wg     sync.WaitGroup
	closed atomic.Bool
	connN  int64
}

func New(s spec.UpstreamSpec, scale float64, store *events.Store) *Server {
	return &Server{spec: s, scale: scale, store: store}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	s.ln = ln
	s.spec.Addr = ln.Addr().String()
	s.wg.Add(1)
	go s.serve()
	return nil
}

func (s *Server) Addr() string { return s.spec.Addr }

func (s *Server) Stop() {
	s.closed.Store(true)
	_ = s.ln.Close()
	s.wg.Wait()
}

func (s *Server) serve() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.handle(c)
	}
}

func (s *Server) scaled(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(float64(d) * s.scale)
}

// closeConn 按画像规定的方式关闭：RST 用 SO_LINGER=0，否则优雅 FIN。
func (s *Server) closeConn(c net.Conn, reason string, connID string, age time.Duration, reqs int, sentClose bool) {
	ev := events.Event{
		Kind:        events.EvUpIdleClose,
		Upstream:    s.spec.Name,
		ConnID:      connID,
		CloseReason: reason,
		CloseStyle:  string(s.spec.CloseStyle),
		SentClose:   sentClose,
		ConnAgeMS:   age.Milliseconds(),
		ConnRequests: reqs,
	}
	if reason == "max_life" || reason == "max_requests" {
		ev.Kind = events.EvUpLifeClose
	}
	if s.spec.CloseStyle == spec.CloseRST {
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
	}
	_ = c.Close()
	s.store.Emit(ev)
}

func (s *Server) handle(raw net.Conn) {
	defer s.wg.Done()
	defer raw.Close()

	c := raw
	born := time.Now()
	idle := s.scaled(s.spec.IdleTimeout)
	life := s.scaled(s.spec.MaxLife)

	// 连接 ID 以网关在第一个请求里带的 X-Lab-Conn 为准；拿不到就本地编一个
	connID := ""
	var reqs int
	var sentClose bool
	closer := &oneShot{}

	if life > 0 {
		time.AfterFunc(life, func() {
			if closer.trySet("max_life") {
				s.closeConn(c, "max_life", connID, time.Since(born), reqs, sentClose)
			}
		})
	}

	reader := bufio.NewReader(c)
	for {
		if closer.isSet() {
			return
		}
		// 空闲超时直接用读截止时间实现：等下一个请求头期间到期即空闲关闭
		if idle > 0 {
			_ = c.SetReadDeadline(time.Now().Add(idle))
		}
		line, err := readRequestLine(reader)
		if err != nil {
			if closer.isSet() {
				return // 寿命定时器已经记录过事件
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				reason := "idle_timeout"
				closer.trySet(reason)
				s.closeConn(c, reason, connID, time.Since(born), reqs, sentClose)
				return
			}
			// 客户端主动关 / RST / EOF：不是上游发起的，不产生上游关闭事件
			return
		}
		// 收到请求头，清掉空闲截止时间，慢处理不应被空闲超时杀掉
		_ = c.SetReadDeadline(time.Time{})

		parts := strings.Split(line, " ")
		method, target := "GET", "/"
		if len(parts) >= 2 {
			method, target = parts[0], parts[1]
		}
		headers, cl, hErr := readHeaders(reader)
		if hErr != nil {
			return
		}
		if connID == "" {
			connID = headers.Get("X-Lab-Conn")
			s.store.Emit(events.Event{
				Kind:     events.EvUpAccept,
				Upstream: s.spec.Name,
				ConnID:   connID,
				ConnAgeMS: time.Since(born).Milliseconds(),
			})
		}
		reqID := headers.Get("X-Lab-Req")
		// 读完 body，连接才能复用于下一个请求
		if cl > 0 {
			if _, err := io.CopyN(io.Discard, reader, cl); err != nil {
				return
			}
		}
		reqs++
		s.store.Emit(events.Event{
			Kind:       events.EvUpRequest,
			Upstream:   s.spec.Name,
			ConnID:     connID,
			RequestID:  reqID,
			Method:     method,
			ConnAgeMS:  time.Since(born).Milliseconds(),
			ConnRequests: reqs,
		})

		// 故障注入：500 与慢处理（用于检验归因能否区分真实上游故障）
		status := 200
		if s.spec.Inject500 > 0 && pseudoRandom(reqID, 1) < s.spec.Inject500 {
			status = 500
			s.store.Emit(events.Event{Kind: events.EvUpFault, Upstream: s.spec.Name,
				ConnID: connID, RequestID: reqID, StatusCode: 500, CloseReason: "injected_500"})
		}
		if s.spec.SlowChance > 0 && pseudoRandom(reqID, 2) < s.spec.SlowChance {
			s.store.Emit(events.Event{Kind: events.EvUpFault, Upstream: s.spec.Name,
				ConnID: connID, RequestID: reqID, CloseReason: "injected_slow"})
			time.Sleep(s.scaled(s.spec.SlowDelay))
		}

		// 决定这条连接处理完这个请求后是否关闭
		willClose := false
		reason := ""
		if strings.EqualFold(headers.Get("Connection"), "close") {
			willClose, reason = true, "client_close"
		} else if s.spec.MaxRequests > 0 && reqs >= s.spec.MaxRequests {
			willClose, reason = true, "max_requests"
		} else if life > 0 && time.Since(born) >= life {
			willClose, reason = true, "max_life"
		}
		connHdr := "keep-alive"
		if willClose && s.spec.SendClose {
			connHdr = "close"
			sentClose = true
		}
		body := fmt.Sprintf("ok %s %s attempt-seq=%d", s.spec.Name, target, reqs)
		out := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Type: text/plain\r\nContent-Length: %d\r\nConnection: %s\r\nX-Lab-Conn: %s\r\nX-Lab-Req: %s\r\n\r\n%s",
			status, http.StatusText(status), len(body), connHdr, connID, reqID, body)
		if _, err := c.Write([]byte(out)); err != nil {
			return
		}
		s.store.Emit(events.Event{
			Kind:        events.EvUpResponse,
			Upstream:    s.spec.Name,
			ConnID:      connID,
			RequestID:   reqID,
			StatusCode:  status,
			ConnAgeMS:   time.Since(born).Milliseconds(),
			ConnRequests: reqs,
			SentClose:   connHdr == "close",
		})

		if willClose {
			if closer.trySet(reason) {
				s.closeConn(c, reason, connID, time.Since(born), reqs, sentClose)
			}
			return
		}
	}
}

// readRequestLine 读 HTTP 请求行，跳过空行。
func readRequestLine(r *bufio.Reader) (string, error) {
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			continue
		}
		return line, nil
	}
}

func readHeaders(r *bufio.Reader) (http.Header, int64, error) {
	h := http.Header{}
	var cl int64 = -1
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, 0, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		if i := strings.IndexByte(line, ':'); i > 0 {
			k := strings.TrimSpace(line[:i])
			v := strings.TrimSpace(line[i+1:])
			h.Add(k, v)
			if strings.EqualFold(k, "Content-Length") {
				if n, err := strconv.ParseInt(v, 10, 64); err == nil {
					cl = n
				}
			}
		}
	}
	if cl < 0 {
		cl = 0
	}
	return h, cl, nil
}

// pseudoRandom 用请求 ID 做确定性伪随机，保证同一请求在重复实验里故障一致。
func pseudoRandom(id string, salt int64) float64 {
	var h uint64 = uint64(salt)
	for _, b := range []byte(id) {
		h = h*131 + uint64(b)
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return float64(h%10000) / 10000
}

// oneShot 模拟 atomic.String 的 CAS 语义（Go 1.27 无该类型），
// 保证寿命定时器与读循环只有一方能触发关闭。
type oneShot struct {
	mu    sync.Mutex
	value string
}

func (o *oneShot) trySet(v string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.value != "" {
		return false
	}
	o.value = v
	return true
}

func (o *oneShot) isSet() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.value != ""
}
