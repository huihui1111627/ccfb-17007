package gateway

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"staleconnlab/internal/events"
)

// Request 网关收到的一次业务请求。
type Request struct {
	Upstream  string
	RequestID string
	Method    string
	Path      string
	Body      []byte
}

// Response 一次请求的最终结果（重试对调用方透明）。
type Response struct {
	StatusCode int
	ErrClass   string
	ErrText    string
	Attempts   int
	Retried    bool
}

// idempotentMethods 只有这些方法允许在连接类错误上自动重试。
var idempotentMethods = map[string]bool{
	"GET": true, "HEAD": true, "PUT": true, "DELETE": true, "OPTIONS": true, "TRACE": true,
}

func (c *Client) getPool(up string) *pool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pools[up]
}

// Do 执行请求，含网关侧超时、错误分类与幂等重试。
func (c *Client) Do(req Request) Response {
	p := c.getPool(req.Upstream)
	if p == nil {
		return Response{ErrClass: ErrDial, ErrText: "no pool configured"}
	}
	cfg := p.cfg
	deadline := time.Now().Add(c.scaled(cfg.ReqTimeout))
	const maxAttempts = 2
	var last Response

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			last = Response{ErrClass: ErrTimeout, ErrText: "request budget exhausted before attempt", Attempts: attempt - 1}
			break
		}
		c.store.Emit(events.Event{
			Kind:      events.EvGWAttempt,
			Upstream:  req.Upstream,
			RequestID: req.RequestID,
			Attempt:   attempt,
			Method:    req.Method,
		})
		start := time.Now()
		status, class, text, conn, reused := c.roundTrip(p, req, attempt, remaining)
		latency := time.Since(start)

		c.store.Emit(events.Event{
			Kind:       events.EvGWResult,
			Upstream:   req.Upstream,
			ConnID:     connIDOf(conn),
			RequestID:  req.RequestID,
			Attempt:    attempt,
			Method:     req.Method,
			StatusCode: status,
			ErrClass:   class,
			ErrText:    text,
			LatencyMS:  latency.Milliseconds(),
			Reused:     reused,
		})
		last = Response{StatusCode: status, ErrClass: class, ErrText: text, Attempts: attempt}

		// 只有连接类错误才考虑重试；5xx 是上游真返回的，重试无意义且可能放大故障
		retryable := class == ErrStaleReuse || class == ErrOtherIO
		if !retryable || !cfg.RetryIdem || !idempotentMethods[req.Method] || attempt == maxAttempts {
			break
		}
		last.Retried = true
		c.store.Emit(events.Event{
			Kind:      events.EvGWRetry,
			Upstream:  req.Upstream,
			RequestID: req.RequestID,
			Attempt:   attempt,
			Retry:     true,
			ErrClass:  class,
			ErrText:   "scheduling idempotent retry",
		})
	}
	return last
}

func connIDOf(c *pconn) string {
	if c == nil {
		return ""
	}
	return c.id
}

// classifyConnError 把底层 I/O 错误映射成网关错误分类。
// 关键区分：写请求阶段的 EOF/reset/broken pipe 是"复用了已关闭连接"的典型特征；
// 超时则可能是黑洞设备，也可能是上游真的慢，需要真值层裁决。
func classifyConnError(err error, wroteRequest bool) string {
	if err == nil {
		return ErrOK
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return ErrTimeout
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		if wroteRequest {
			return ErrStaleReuse
		}
		return ErrProtocol
	}
	msg := err.Error()
	if strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection refused") {
		if wroteRequest {
			return ErrStaleReuse
		}
		return ErrOtherIO
	}
	return ErrOtherIO
}

// roundTrip 单次尝试：取连接 -> 写请求 -> 读完整响应 -> 归还/关闭连接。
func (c *Client) roundTrip(p *pool, req Request, attempt int, budget time.Duration) (status int, class, text string, used *pconn, reused bool) {
	conn, err := p.getConn()
	if err != nil {
		return 0, ErrDial, err.Error(), nil, false
	}
	used = conn
	reused = conn.reqs > 0

	raw := conn.raw
	_ = raw.SetDeadline(time.Now().Add(budget))
	defer raw.SetDeadline(time.Time{})

	// 1) 写请求
	bodyLen := len(req.Body)
	reqText := fmt.Sprintf("%s %s HTTP/1.1\r\nHost: %s\r\nX-Lab-Conn: %s\r\nX-Lab-Req: %s\r\nX-Lab-Attempt: %d\r\nContent-Length: %d\r\nConnection: keep-alive\r\n\r\n",
		req.Method, req.Path, req.Upstream, conn.id, req.RequestID, attempt, bodyLen)
	if _, err := raw.Write(append([]byte(reqText), req.Body...)); err != nil {
		class = classifyConnError(err, true)
		text = err.Error()
		conn.reqs++
		p.putConn(conn, false, "write_error:"+class)
		return 0, class, text, conn, reused
	}

	// 2) 读响应行 + 头（reader 挂在连接上，跨复用时缓冲不丢）
	reader := conn.reader
	statusLine, err := readLine(reader)
	wroteRequest := true
	if err != nil {
		class = classifyConnError(err, wroteRequest)
		text = err.Error()
		conn.reqs++
		p.putConn(conn, false, "read_status:"+class)
		return 0, class, text, conn, reused
	}
	fields := strings.SplitN(statusLine, " ", 3)
	if len(fields) < 2 || !strings.HasPrefix(fields[0], "HTTP/") {
		conn.reqs++
		p.putConn(conn, false, "bad_status_line")
		return 0, ErrProtocol, "bad status line: " + statusLine, conn, reused
	}
	status, _ = strconv.Atoi(fields[1])

	headers, cl, err := readRespHeaders(reader)
	if err != nil {
		class = classifyConnError(err, wroteRequest)
		conn.reqs++
		p.putConn(conn, false, "read_headers:"+class)
		return 0, class, err.Error(), conn, reused
	}
	peerClose := strings.EqualFold(headers["Connection"], "close")

	// 3) 读 body（Content-Length 定长，本实验只用这种）
	if cl > 0 {
		if _, err := io.CopyN(io.Discard, reader, cl); err != nil {
			class = classifyConnError(err, wroteRequest)
			conn.reqs++
			p.putConn(conn, false, "read_body:"+class)
			return 0, class, err.Error(), conn, reused
		}
	}
	conn.reqs++

	if status >= 500 {
		// 上游真实业务故障：连接本身是好的（响应完整读完），可安全回池
		p.putConn(conn, !peerClose, ternary(peerClose, "peer_connection_close", "ok_5xx"))
		return status, ErrUpstream5xx, "upstream status " + strconv.Itoa(status), conn, reused
	}
	if peerClose {
		p.putConn(conn, false, "peer_connection_close")
		return status, ErrOK, "", conn, reused
	}
	p.putConn(conn, true, "ok")
	return status, ErrOK, "", conn, reused
}

func ternary(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	return strings.TrimRight(line, "\r\n"), err
}

func readRespHeaders(r *bufio.Reader) (map[string]string, int64, error) {
	h := map[string]string{}
	var cl int64 = -1
	for {
		line, err := readLine(r)
		if err != nil {
			return nil, 0, err
		}
		if line == "" {
			break
		}
		if i := strings.IndexByte(line, ':'); i > 0 {
			k := strings.TrimSpace(line[:i])
			v := strings.TrimSpace(line[i+1:])
			h[http.CanonicalHeaderKey(k)] = v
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
