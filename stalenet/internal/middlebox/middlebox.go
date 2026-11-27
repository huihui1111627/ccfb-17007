// Package middlebox is a transparent TCP proxy that silently kills idle
// connections — modelling a load balancer / NAT / firewall in front of an
// upstream. Two kill styles are supported:
//
//   - rst:       RST both legs; the gateway gets ECONNRESET on reuse.
//   - blackhole: stop forwarding and drop the upstream leg while leaving the
//     gateway-side socket open. Writes succeed locally, reads hang
//     until the gateway's own request timeout. No FIN or RST ever
//     reaches the gateway — the classic silent idle drop.
//
// Lifecycle note. The upstream behind the box may itself have an idle timeout
// longer or shorter than the appliance's DropIdle. When the upstream closes
// first it only shuts the *server* leg; the session (and the gateway-facing
// socket) must stay alive until either the appliance's own idle policy fires
// or the gateway disconnects. Otherwise the middlebox could never enforce a
// drop shorter than the upstream's timeout — the exact behaviour under test.
package middlebox

import (
	"bufio"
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

type Box struct {
	cfg        config.MiddleboxConfig
	upstream   string
	upstreamNm string
	sink       *events.Sink
	ln         net.Listener
	stop       chan struct{}
	wg         sync.WaitGroup
}

func New(cfg config.MiddleboxConfig, upstreamAddr, upstreamName string, sink *events.Sink) *Box {
	return &Box{cfg: cfg, upstream: upstreamAddr, upstreamNm: upstreamName, sink: sink, stop: make(chan struct{})}
}

func (b *Box) Start() error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	b.ln = ln
	b.wg.Add(1)
	go b.acceptLoop()
	return nil
}

func (b *Box) Addr() string { return b.ln.Addr().String() }

func (b *Box) Stop() {
	close(b.stop)
	_ = b.ln.Close()
	b.wg.Wait()
}

func (b *Box) acceptLoop() {
	defer b.wg.Done()
	for {
		c, err := b.ln.Accept()
		if err != nil {
			select {
			case <-b.stop:
				return
			default:
				continue
			}
		}
		b.wg.Add(1)
		go b.session(c)
	}
}

type session struct {
	box         *Box
	client      net.Conn
	server      net.Conn
	serverMu    sync.Mutex // serializes writes to the server leg
	lastActive  atomic.Int64
	busy        atomic.Int32
	dead        atomic.Bool
	gwConnID    atomic.Value
	gatewayGone chan struct{} // closed when the gateway-facing leg ends
}

func (b *Box) session(client net.Conn) {
	defer b.wg.Done()
	defer client.Close()

	server, err := net.DialTimeout("tcp", b.upstream, 2*time.Second)
	if err != nil {
		return
	}
	defer server.Close()

	s := &session{
		box:         b,
		client:      client,
		server:      server,
		gatewayGone: make(chan struct{}),
	}
	s.lastActive.Store(time.Now().UnixNano())

	go s.pumpResponse() // upstream -> gateway; ending here does NOT kill the session
	go s.watchdog()     // owns idle teardown
	s.pumpRequests()    // gateway -> upstream; blocks until the gateway leaves
	// pumpRequests returned: the gateway closed the leg.
	close(s.gatewayGone)
}

// pumpRequests forwards gateway -> upstream until the gateway disconnects.
func (s *session) pumpRequests() {
	br := bufio.NewReader(s.client)
	for {
		if s.dead.Load() {
			// Blackholed: keep draining the client socket so its writes keep
			// succeeding and it sees no FIN/RST.
			s.drainClientUntilGone()
			return
		}
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		s.busy.Add(1)
		var headerBuf strings.Builder
		headerBuf.WriteString(line)
		contentLength := 0
		var gwID string
		for {
			h, err := br.ReadString('\n')
			if err != nil {
				return
			}
			headerBuf.WriteString(h)
			if h == "\r\n" || h == "\n" {
				break
			}
			lower := strings.ToLower(h)
			if strings.HasPrefix(lower, "content-length:") {
				n, _ := strconv.Atoi(strings.TrimSpace(h[strings.Index(h, ":")+1:]))
				contentLength = n
			}
			if strings.HasPrefix(lower, "x-gw-conn-id:") {
				gwID = strings.TrimSpace(h[strings.Index(h, ":")+1:])
			}
		}
		if gwID != "" {
			s.gwConnID.Store(gwID)
		}
		s.serverMu.Lock()
		_, werr := io.WriteString(s.server, headerBuf.String())
		s.serverMu.Unlock()
		if werr != nil {
			// Upstream leg gone (upstream idle-closed). Keep the session and
			// the gateway socket alive; the appliance idle policy still owns
			// the teardown. Future requests will be re-dialed by the gateway
			// after the appliance drops this (now half-open) conn.
			s.busy.Add(-1)
			s.lastActive.Store(time.Now().UnixNano())
			continue
		}
		if contentLength > 0 {
			s.serverMu.Lock()
			_, err := io.CopyN(s.server, br, int64(contentLength))
			s.serverMu.Unlock()
			if err != nil {
				s.busy.Add(-1)
				return
			}
		}
		s.busy.Add(-1)
		s.lastActive.Store(time.Now().UnixNano())
	}
}

// pumpResponse forwards upstream -> gateway. If the upstream idles out first,
// this pump simply ends; the session deliberately stays up.
func (s *session) pumpResponse() {
	buf := make([]byte, 32*1024)
	for {
		n, err := s.server.Read(buf)
		if n > 0 {
			if _, werr := s.client.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// watchdog enforces the appliance idle policy.
func (s *session) watchdog() {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-s.box.stop:
			return
		case <-s.gatewayGone:
			return
		case now := <-t.C:
			if s.dead.Load() || s.busy.Load() != 0 {
				continue
			}
			idle := now.Sub(time.Unix(0, s.lastActive.Load()))
			if idle < s.box.cfg.DropIdle {
				continue
			}
			s.dead.Store(true)
			gwID, _ := s.gwConnID.Load().(string)
			idleMs := idle.Milliseconds()
			// The gateway's RemoteAddr is the box's listener address (the
			// dial target), so that is the PeerKey that joins its events.
			peer := s.box.ln.Addr().String()
			switch s.box.cfg.DropStyle {
			case config.CloseBlackhole:
				// Close the upstream leg, keep the gateway socket open and
				// stop forwarding. pumpRequests flips into drain mode.
				s.serverMu.Lock()
				_ = s.server.Close()
				s.serverMu.Unlock()
				s.box.sink.Emit(events.Event{
					Kind: events.KindMiddleboxDrop, Upstream: s.box.upstreamNm,
					GwConnID: gwID, PeerKey: peer, IdleMs: idleMs, Reason: "middlebox-blackhole",
					Detail: fmt.Sprintf("drop_idle=%s", s.box.cfg.DropIdle),
				})
				return
			default:
				if tcp, ok := s.client.(*net.TCPConn); ok {
					_ = tcp.SetLinger(0)
				}
				s.serverMu.Lock()
				_ = s.server.Close()
				s.serverMu.Unlock()
				_ = s.client.Close()
				s.box.sink.Emit(events.Event{
					Kind: events.KindMiddleboxDrop, Upstream: s.box.upstreamNm,
					GwConnID: gwID, PeerKey: peer, IdleMs: idleMs, Reason: "middlebox-rst",
					Detail: fmt.Sprintf("drop_idle=%s", s.box.cfg.DropIdle),
				})
				return
			}
		}
	}
}

// drainClientUntilGone reads and discards gateway bytes on a blackholed conn
// until the gateway closes it (its request timeout will do so).
func (s *session) drainClientUntilGone() {
	buf := make([]byte, 4096)
	for {
		_ = s.client.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := s.client.Read(buf); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				select {
				case <-s.box.stop:
					return
				default:
					continue
				}
			}
			return
		}
	}
}
