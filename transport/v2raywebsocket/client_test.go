package v2raywebsocket

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"
)

// invalidDeadlineConn mirrors connections such as TCP Fast Open's slowOpenConn
// or a detour ending in another framed transport conn: SetDeadline fails with
// os.ErrInvalid before the stream is established.
type invalidDeadlineConn struct {
	net.Conn
}

func (c *invalidDeadlineConn) SetDeadline(time.Time) error      { return os.ErrInvalid }
func (c *invalidDeadlineConn) SetReadDeadline(time.Time) error  { return os.ErrInvalid }
func (c *invalidDeadlineConn) SetWriteDeadline(time.Time) error { return os.ErrInvalid }

func startWebsocketHandshakeListener(t *testing.T, payload []byte) (net.Conn, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	serverErr := make(chan error, 1)
	go func() {
		serverConn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		serverErr <- serveWebsocketHandshake(serverConn, payload, "")
	}()
	rawConn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = rawConn.Close() })
	return rawConn, serverErr
}

func TestDialContextUpgradesWithoutDeadlineSupport(t *testing.T) {
	payload := []byte("slow-open-payload")
	rawConn, serverErr := startWebsocketHandshakeListener(t, payload)
	client := &Client{
		dialer:     &websocketQueueDialer{conns: []net.Conn{&invalidDeadlineConn{Conn: rawConn}}},
		requestURL: url.URL{Scheme: "ws", Host: "example.test", Path: "/tunnel"},
		headers:    make(http.Header),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := client.DialContext(ctx)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	actual := make([]byte, len(payload))
	if _, err = io.ReadFull(conn, actual); err != nil {
		_ = conn.Close()
		t.Fatalf("ReadFull: %v", err)
	}
	if !bytes.Equal(actual, payload) {
		_ = conn.Close()
		t.Fatalf("payload = %q, want %q", actual, payload)
	}
	if _, err = conn.Write([]byte("reply")); err != nil {
		_ = conn.Close()
		t.Fatalf("Write: %v", err)
	}
	if err = conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err = <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestEarlyWebsocketUpgradesWithoutDeadlineSupport(t *testing.T) {
	rawConn, serverErr := startWebsocketHandshakeListener(t, nil)
	client := &Client{
		dialer:              &websocketQueueDialer{conns: []net.Conn{&invalidDeadlineConn{Conn: rawConn}}},
		requestURL:          url.URL{Scheme: "ws", Host: "example.test", Path: "/tunnel"},
		headers:             make(http.Header),
		maxEarlyData:        32,
		earlyDataHeaderName: "X-Early-Data",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := client.DialContext(ctx)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	if _, err = conn.Write([]byte("early-data")); err != nil {
		_ = conn.Close()
		t.Fatalf("Write: %v", err)
	}
	if err = conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err = <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestDialContextHandshakeTimeout(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	release := make(chan struct{})
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		request, err := http.ReadRequest(bufio.NewReader(serverSide))
		if err != nil {
			return
		}
		request.Body.Close()
		<-release
	}()
	t.Cleanup(func() {
		close(release)
		_ = serverSide.Close()
		<-serverDone
	})
	originalTimeout := handshakeTimeout
	handshakeTimeout = 100 * time.Millisecond
	t.Cleanup(func() { handshakeTimeout = originalTimeout })

	client := &Client{
		dialer:     &websocketQueueDialer{conns: []net.Conn{clientSide}},
		requestURL: url.URL{Scheme: "ws", Host: "example.test", Path: "/tunnel"},
		headers:    make(http.Header),
	}
	type dialResult struct {
		conn *WebsocketConn
		err  error
	}
	results := make(chan dialResult, 1)
	start := time.Now()
	go func() {
		conn, err := client.DialContext(context.Background())
		var websocketConn *WebsocketConn
		if conn != nil {
			websocketConn = conn.(*WebsocketConn)
		}
		results <- dialResult{conn: websocketConn, err: err}
	}()
	select {
	case result := <-results:
		elapsed := time.Since(start)
		if result.conn != nil {
			_ = result.conn.Close()
			t.Fatal("DialContext returned a connection after the handshake timed out")
		}
		if !errors.Is(result.err, context.DeadlineExceeded) {
			t.Fatalf("DialContext error = %v, want context.DeadlineExceeded", result.err)
		}
		if elapsed > 5*time.Second {
			t.Fatalf("handshake timeout took %v, want well under %v", elapsed, 5*time.Second)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DialContext did not honor the handshake timeout")
	}
}

func TestDialContextParentCancellationCause(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(net.ErrClosed)
	client := &Client{
		dialer:     &websocketQueueDialer{conns: []net.Conn{clientSide}},
		requestURL: url.URL{Scheme: "ws", Host: "example.test", Path: "/tunnel"},
		headers:    make(http.Header),
	}
	conn, err := client.DialContext(ctx)
	if conn != nil {
		_ = conn.Close()
		t.Fatal("DialContext returned a connection for a canceled context")
	}
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("DialContext error = %v, want net.ErrClosed", err)
	}
}
