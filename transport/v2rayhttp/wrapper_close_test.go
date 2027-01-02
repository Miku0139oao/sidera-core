package v2rayhttp

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
)

func TestHTTP2WrapperCloseAbortsWriteBlockedOnFlowControl(t *testing.T) {
	handlerDone := make(chan struct{})
	closeDone := make(chan struct{})
	server := newUnencryptedHTTP2Server(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		defer close(handlerDone)
		writer.WriteHeader(http.StatusOK)
		flusher := writer.(http.Flusher)
		flusher.Flush()
		conn := NewHTTP2Wrapper(&ServerHTTPConn{NewHTTPConn(request.Body, writer), flusher}, writer)
		var written atomic.Int64
		writeDone := make(chan struct{})
		go func() {
			defer close(writeDone)
			for {
				n, err := conn.Write(make([]byte, 32*1024))
				if err != nil {
					return
				}
				written.Add(int64(n))
			}
		}()
		// Wait until the client window is exhausted.
		for previous := int64(-1); previous != written.Load() || previous == 0; {
			previous = written.Load()
			time.Sleep(100 * time.Millisecond)
		}
		_ = conn.Close()
		close(closeDone)
		<-writeDone
		conn.CloseWrapper()
		// A late Close must not touch the response writer.
		_ = conn.Close()
	}))
	defer server.Close()
	transport := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, network, addr)
		},
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := transport.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	// Close the body only after the handler finished: never reading it is what
	// keeps the window closed.
	defer response.Body.Close()
	for name, done := range map[string]chan struct{}{"Close": closeDone, "handler": handlerDone} {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal(name, " is blocked")
		}
	}
}

func newUnencryptedHTTP2Server(handler http.Handler) *httptest.Server {
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	return server
}
