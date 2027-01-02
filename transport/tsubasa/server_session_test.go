package tsubasa

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func startTestSession(t *testing.T, delay time.Duration, cfg ServerConfig) (*Server, func() *Client) {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Password, cfg.MTU = "test-shared-password-12345", 1452
	srv, err := NewServer(context.Background(), newSimulatedLink(pc, delay, 0), cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	srv.Start()
	t.Cleanup(func() { _ = srv.Close() })
	return srv, func() *Client {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		client, err := (&Config{Password: cfg.Password, Paths: 1, MTU: cfg.MTU}).Dial(ctx, func(context.Context) (net.Conn, error) {
			return net.Dial("udp4", pc.LocalAddr().String())
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		return client
	}
}

func eventually(t *testing.T, message string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !condition(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(message)
		}
	}
}

func receiveOne[T any](t *testing.T, name string, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for ", name)
		panic("unreachable")
	}
}

var testUDPDestination = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 53}

func TestServerUDPDuringDownload(t *testing.T) {
	flows := make(chan net.PacketConn, 1)
	_, dial := startTestSession(t, 40*time.Millisecond, ServerConfig{
		OnStream: func(_ context.Context, conn net.Conn, _ string, _ net.Addr) {
			defer conn.Close()
			block := make([]byte, 64<<10)
			for {
				if _, err := conn.Write(block); err != nil {
					return
				}
			}
		},
		OnPacket: func(_ context.Context, conn net.PacketConn, _ string, _ net.Addr) { flows <- conn },
	})
	client := dial()
	packetConn, err := client.ListenPacket()
	if err != nil {
		t.Fatal(err)
	}
	defer packetConn.Close()
	if _, err = packetConn.WriteTo([]byte("hello"), testUDPDestination); err != nil {
		t.Fatal(err)
	}
	server := receiveOne(t, "UDP flow", flows)
	stream, err := client.OpenStream(context.Background(), "example.org:80")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	go func() { _, _ = io.Copy(io.Discard, stream) }()
	received := make(chan struct{}, 1<<16)
	go func() {
		buffer := make([]byte, 2048)
		for {
			if _, _, err := packetConn.ReadFrom(buffer); err != nil {
				return
			}
			received <- struct{}{}
		}
	}()
	time.Sleep(500 * time.Millisecond) // The download fills the window.
	const count = 200
	_ = server.SetWriteDeadline(time.Now().Add(20 * time.Second))
	var slowest time.Duration
	for i := range count {
		started := time.Now()
		if _, err = server.WriteTo([]byte("reply"), nil); err != nil {
			t.Fatalf("reply %d: %v", i, err)
		}
		slowest = max(slowest, time.Since(started))
		time.Sleep(2 * time.Millisecond)
	}
	t.Log("slowest reply: ", slowest)
	eventually(t, "replies were lost", func() bool { return len(received) >= count*9/10 })

	if _, err = server.WriteTo(make([]byte, 1472), nil); err != nil {
		t.Fatal("an oversized datagram must not end the flow: ", err)
	}
}

func TestServerUDPFlowClose(t *testing.T) {
	flows := make(chan net.PacketConn, 2)
	_, dial := startTestSession(t, 0, ServerConfig{
		OnPacket: func(_ context.Context, conn net.PacketConn, _ string, _ net.Addr) { flows <- conn },
	})
	client := dial()
	packetConn, err := client.ListenPacket()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = packetConn.WriteTo([]byte("first"), testUDPDestination); err != nil {
		t.Fatal(err)
	}
	first := receiveOne(t, "first flow", flows)
	// The flow timed out on the server. The client has to open another one.
	_ = first.Close()
	eventually(t, "the client was not told that the flow is gone", func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.flows) == 0
	})
	if _, err = packetConn.WriteTo([]byte("second"), testUDPDestination); err != nil {
		t.Fatal(err)
	}
	second := receiveOne(t, "second flow", flows)
	_ = packetConn.Close()
	_ = second.SetReadDeadline(time.Now().Add(5 * time.Second))
	buffer := make([]byte, 64)
	n, _, err := second.ReadFrom(buffer)
	if err != nil || string(buffer[:n]) != "second" {
		t.Fatalf("read %q: %v", buffer[:n], err)
	}
	if _, _, err = second.ReadFrom(buffer); !errors.Is(err, net.ErrClosed) {
		t.Fatal("the server did not notice that the client closed the flow: ", err)
	}
}

func TestServerStreamHalfClose(t *testing.T) {
	uploaded := make(chan []byte, 1)
	_, dial := startTestSession(t, 10*time.Millisecond, ServerConfig{
		OnStream: func(_ context.Context, conn net.Conn, _ string, _ net.Addr) {
			defer conn.Close()
			_, _ = conn.Write([]byte("response"))
			if err := conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
				t.Error(err)
			}
			if _, err := conn.Write([]byte("late")); !errors.Is(err, net.ErrClosed) {
				t.Error("write after CloseWrite: ", err)
			}
			content, _ := io.ReadAll(conn)
			uploaded <- content
		},
	})
	stream, err := dial().OpenStream(context.Background(), "example.org:80")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	if content, err := io.ReadAll(stream); err != nil || string(content) != "response" {
		t.Fatalf("read %q: %v", content, err)
	}
	payload := bytes.Repeat([]byte("upload"), 100_000)
	if _, err = stream.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err = stream.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(receiveOne(t, "upload", uploaded), payload) {
		t.Fatal("the upload was truncated")
	}
}

func TestServerNoticesDelayedFIN(t *testing.T) {
	finished := make(chan error, 1)
	_, dial := startTestSession(t, 0, ServerConfig{
		OnStream: func(_ context.Context, conn net.Conn, _ string, _ net.Addr) {
			defer conn.Close()
			_ = conn.(interface{ CloseWrite() error }).CloseWrite()
			_, err := io.Copy(io.Discard, conn)
			finished <- err
		},
	})
	stream, err := dial().OpenStream(context.Background(), "example.org:80")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err = stream.Write([]byte("upload")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond) // The server has read everything and waits.
	if err = stream.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err = receiveOne(t, "the FIN", finished); err != nil {
		t.Fatal(err)
	}
}

func TestServerStopsAbandonedDownload(t *testing.T) {
	for _, test := range []struct {
		name string
		read int64
		wait time.Duration
	}{
		{"active", 1 << 20, 0},
		// The server waits for a window that the client does not open anymore.
		{"window exhausted", 1, time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			stopped := make(chan struct{})
			_, dial := startTestSession(t, 0, ServerConfig{
				StreamWindow: 2 << 20,
				OnStream: func(_ context.Context, conn net.Conn, _ string, _ net.Addr) {
					defer close(stopped)
					defer conn.Close()
					block := make([]byte, 64<<10)
					for {
						if _, err := conn.Write(block); err != nil {
							return
						}
					}
				},
			})
			stream, err := dial().OpenStream(context.Background(), "example.org:80")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.CopyN(io.Discard, stream, test.read); err != nil {
				t.Fatal(err)
			}
			time.Sleep(test.wait)
			_ = stream.Close()
			receiveOne(t, "the server to stop sending", stopped)
		})
	}
}

func TestServerStopsRejectedUpload(t *testing.T) {
	for _, test := range []struct {
		name string
		wait time.Duration
	}{{"active", 0}, {"window exhausted", time.Second}} {
		t.Run(test.name, func(t *testing.T) {
			response := bytes.Repeat([]byte("rejected"), 10_000)
			_, dial := startTestSession(t, 20*time.Millisecond, ServerConfig{
				StreamWindow: 1 << 20,
				OnStream: func(_ context.Context, conn net.Conn, _ string, _ net.Addr) {
					time.Sleep(test.wait)
					_, _ = conn.Write(response)
					_ = conn.Close()
				},
			})
			stream, err := dial().OpenStream(context.Background(), "example.org:80")
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				block := make([]byte, 64<<10)
				for {
					if _, err := stream.Write(block); err != nil {
						return
					}
				}
			}()
			receiveOne(t, "the client to stop sending", stopped)
			_ = stream.SetReadDeadline(time.Now().Add(5 * time.Second))
			if content, err := io.ReadAll(stream); err != nil || !bytes.Equal(content, response) {
				t.Fatalf("the response was truncated to %d bytes: %v", len(content), err)
			}
		})
	}
}

func TestDatagramsDoNotHoldBackStreams(t *testing.T) {
	var s sender
	s.initServer(serverMaxSendWindow)
	s.paceGap = time.Millisecond
	now := time.Now()
	emit := func([]byte) error { s.paceAccount(now); return nil }
	for range 1000 {
		if err := s.queue(streamFrame{kind: frameDatagram, id: 1, data: []byte("reply")}, true, 1400, now, emit); err != nil {
			t.Fatal(err)
		}
	}
	if wait := s.paceWait(now); wait > 0 {
		t.Fatal("streams have to wait for ", wait)
	}
}

// stuckConn blocks writes until it is closed, without support for deadlines.
type stuckConn struct {
	net.Conn
	closed chan struct{}
	once   sync.Once
}

func (c *stuckConn) Write([]byte) (int, error) { <-c.closed; return 0, net.ErrClosed }

func (c *stuckConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func TestClientCloseWithStuckPath(t *testing.T) {
	_, dial := startTestSession(t, 0, ServerConfig{})
	session := dial()
	client := &Client{
		paths: []net.Conn{&stuckConn{closed: make(chan struct{})}},
		keys:  session.keys, done: make(chan struct{}), wake: make(chan struct{}),
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		client.Close()
	}()
	receiveOne(t, "Close", closed)
}

func TestServerSessionLifetime(t *testing.T) {
	// The latency exceeds the first retransmission of the handshake.
	srv, dial := startTestSession(t, 300*time.Millisecond, ServerConfig{MaxSessions: 2})
	client := dial()
	eventually(t, "repeated handshakes left sessions behind", func() bool { return srv.numSess.Load() == 1 })
	client.Close()
	eventually(t, "the session outlived its client", func() bool { return srv.numSess.Load() == 0 })
}

func TestServerEvictsIdleSession(t *testing.T) {
	srv, dial := startTestSession(t, 0, ServerConfig{MaxSessions: 1})
	dial()
	var first *serverSession
	srv.sessions.Range(func(_, v any) bool {
		first = v.(*serverSession)
		return false
	})
	srv.mu.Lock()
	evicted := srv.evictIdleLocked(time.Now())
	srv.mu.Unlock()
	if evicted {
		t.Fatal("evicted an active session")
	}
	// The client still sends the first packets of its session.
	eventually(t, "the session did not become quiet", func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		if time.Since(first.lastRecv) < 200*time.Millisecond {
			return false
		}
		first.lastRecv = time.Now().Add(-2 * serverEvictIdle)
		return true
	})
	dial()
	receiveOne(t, "eviction", first.done)
	if n := srv.numSess.Load(); n != 1 {
		t.Fatal("unexpected session count: ", n)
	}
}

func TestServerEvictsHalfOpenSession(t *testing.T) {
	srv, dial := startTestSession(t, 0, ServerConfig{MaxSessions: 1})
	now := time.Now()
	stale := newServerSession(srv, 1, 0, testUDPDestination, now.Add(-2*serverEvictHandshake))
	srv.sessions.Store(stale.id, stale)
	srv.numSess.Add(1)
	dial()
	receiveOne(t, "eviction", stale.done)
}
