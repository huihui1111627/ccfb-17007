package middlebox_test

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/events"
	"stalenet/internal/middlebox"
)

// dumb upstream: accepts and echoes nothing, just holds the connection.
func startDumbUpstream(t *testing.T) (string, net.Listener) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				for {
					if _, err := br.ReadString('\n'); err != nil {
						return
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String(), ln
}

func TestMiddleboxRSTDrop(t *testing.T) {
	upAddr, ln := startDumbUpstream(t)
	defer ln.Close()
	sink := events.NewSink(1000)
	box := middlebox.New(config.MiddleboxConfig{DropIdle: 300 * time.Millisecond, DropStyle: config.CloseRST},
		upAddr, "test-up", sink)
	if err := box.Start(); err != nil {
		t.Fatal(err)
	}
	defer box.Stop()

	c, err := net.Dial("tcp", box.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// send one request so the session sees activity + gw conn id
	fmt.Fprintf(c, "GET / HTTP/1.1\r\nX-Gw-Conn-Id: test-c1\r\nContent-Length: 0\r\n\r\n")
	// now stay idle longer than DropIdle
	time.Sleep(900 * time.Millisecond)

	// the next write/read should fail (RST)
	c.SetDeadline(time.Now().Add(2 * time.Second))
	_, werr := c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	buf := make([]byte, 16)
	_, rerr := c.Read(buf)
	t.Logf("writeErr=%v readErr=%v", werr, rerr)
	if werr == nil && rerr == nil {
		t.Fatal("expected the middlebox to have dropped the idle conn")
	}
	drops := 0
	for _, e := range sink.All() {
		if e.Kind == events.KindMiddleboxDrop {
			drops++
			t.Logf("drop event: %s gw=%s", e.Reason, e.GwConnID)
		}
	}
	if drops == 0 {
		t.Fatal("no middlebox_drop event emitted")
	}
}

func TestMiddleboxBlackholeDrop(t *testing.T) {
	upAddr, ln := startDumbUpstream(t)
	defer ln.Close()
	sink := events.NewSink(1000)
	box := middlebox.New(config.MiddleboxConfig{DropIdle: 300 * time.Millisecond, DropStyle: config.CloseBlackhole},
		upAddr, "test-up-bh", sink)
	if err := box.Start(); err != nil {
		t.Fatal(err)
	}
	defer box.Stop()

	c, err := net.Dial("tcp", box.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprintf(c, "GET / HTTP/1.1\r\nX-Gw-Conn-Id: test-cbh\r\nContent-Length: 0\r\n\r\n")
	time.Sleep(900 * time.Millisecond)

	// Writes into the blackhole succeed locally; the read must time out.
	c.SetDeadline(time.Now().Add(800 * time.Millisecond))
	_, werr := c.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	buf := make([]byte, 16)
	_, rerr := c.Read(buf)
	t.Logf("writeErr=%v readErr=%v", werr, rerr)
	if werr != nil {
		t.Logf("(blackhole writes may still error on some stacks; the key is the read timeout)")
	}
	if rerr == nil {
		t.Fatal("expected the blackholed read to time out")
	}
	drops := 0
	for _, e := range sink.All() {
		if e.Kind == events.KindMiddleboxDrop {
			drops++
		}
	}
	if drops == 0 {
		t.Fatal("no middlebox_drop event emitted for blackhole")
	}
}
