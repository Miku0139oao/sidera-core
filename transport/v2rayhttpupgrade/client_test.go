package v2rayhttpupgrade

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

type upgradeTestDialer struct {
	conn net.Conn
}

func (d *upgradeTestDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return d.conn, nil
}

func (d *upgradeTestDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, io.ErrClosedPipe
}

func TestCoalescedHandshakePayloadPreserved(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	payload := []byte("coalesced-upgrade-payload")
	serverDone := make(chan error, 1)
	go func() {
		defer serverSide.Close()
		request, err := http.ReadRequest(bufio.NewReader(serverSide))
		if err != nil {
			serverDone <- err
			return
		}
		request.Body.Close()
		response := append([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"), payload...)
		_, err = serverSide.Write(response)
		serverDone <- err
	}()

	client := &Client{
		dialer:     &upgradeTestDialer{conn: clientSide},
		requestURL: url.URL{Scheme: "http", Host: "example.test", Path: "/tunnel"},
		headers:    make(http.Header),
		host:       "example.test",
	}
	conn, err := client.DialContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	actual := make([]byte, len(payload))
	if _, err = io.ReadFull(conn, actual); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(actual, payload) {
		t.Fatalf("payload = %q, want %q", actual, payload)
	}
	if err = <-serverDone; err != nil {
		t.Fatal(err)
	}
}

type stalledUpgradeServer struct {
	clientSide net.Conn
	release    chan struct{}
	done       chan struct{}
}

func startStalledUpgradeServer(t *testing.T) *stalledUpgradeServer {
	t.Helper()
	clientSide, serverSide := net.Pipe()
	server := &stalledUpgradeServer{
		clientSide: clientSide,
		release:    make(chan struct{}),
		done:       make(chan struct{}),
	}
	go func() {
		defer close(server.done)
		request, err := http.ReadRequest(bufio.NewReader(serverSide))
		if err != nil {
			return
		}
		request.Body.Close()
		<-server.release
	}()
	t.Cleanup(func() {
		close(server.release)
		_ = serverSide.Close()
		<-server.done
	})
	return server
}

func (s *stalledUpgradeServer) dial(ctx context.Context, t *testing.T) (net.Conn, error) {
	t.Helper()
	client := &Client{
		dialer:     &upgradeTestDialer{conn: s.clientSide},
		requestURL: url.URL{Scheme: "http", Host: "example.test", Path: "/tunnel"},
		headers:    make(http.Header),
		host:       "example.test",
	}
	type dialResult struct {
		conn net.Conn
		err  error
	}
	results := make(chan dialResult, 1)
	go func() {
		conn, err := client.DialContext(ctx)
		results <- dialResult{conn: conn, err: err}
	}()
	select {
	case result := <-results:
		return result.conn, result.err
	case <-time.After(5 * time.Second):
		t.Fatal("DialContext did not return within 5s")
		return nil, nil
	}
}

func TestDialContextHandshakeTimeout(t *testing.T) {
	t.Run("parent_deadline", func(t *testing.T) {
		server := startStalledUpgradeServer(t)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		conn, err := server.dial(ctx, t)
		elapsed := time.Since(start)
		if conn != nil {
			_ = conn.Close()
			t.Fatal("DialContext returned a connection after the handshake timed out")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DialContext error = %v, want context.DeadlineExceeded", err)
		}
		if elapsed > 5*time.Second {
			t.Fatalf("handshake timeout took %v, want well under %v", elapsed, 5*time.Second)
		}
	})
	t.Run("handshake_timeout", func(t *testing.T) {
		originalTimeout := handshakeTimeout
		handshakeTimeout = 100 * time.Millisecond
		t.Cleanup(func() { handshakeTimeout = originalTimeout })
		server := startStalledUpgradeServer(t)
		start := time.Now()
		conn, err := server.dial(context.Background(), t)
		elapsed := time.Since(start)
		if conn != nil {
			_ = conn.Close()
			t.Fatal("DialContext returned a connection after the handshake timed out")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("DialContext error = %v, want context.DeadlineExceeded", err)
		}
		if elapsed > 5*time.Second {
			t.Fatalf("handshake timeout took %v, want well under %v", elapsed, 5*time.Second)
		}
	})
}
