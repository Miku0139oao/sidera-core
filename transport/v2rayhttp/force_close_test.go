//go:build badlinkname

package v2rayhttp

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
)

// ResetTransport reads the unexported connection pool, whose layout differs
// between Go versions, so check its effect on a connection that is in use.
func TestResetTransportClosesActiveHTTP2Connection(t *testing.T) {
	server := newUnencryptedHTTP2Server(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		writer.(http.Flusher).Flush()
		<-request.Context().Done()
	}))
	defer server.Close()
	var dials atomic.Int32
	transport := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			dials.Add(1)
			return new(net.Dialer).DialContext(ctx, network, addr)
		},
	}
	for round := range 3 {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := transport.RoundTrip(request)
		if err != nil {
			t.Fatal(err)
		}
		if count := dials.Load(); count != int32(round+1) {
			t.Fatalf("dials in round %d = %d", round, count)
		}
		ResetTransport(transport)
		readDone := make(chan error, 1)
		go func() {
			_, readErr := io.ReadAll(response.Body)
			readDone <- readErr
		}()
		select {
		case readErr := <-readDone:
			if readErr == nil {
				t.Fatal("the stream ended without an error")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the active connection was not closed")
		}
		response.Body.Close()
	}
}
