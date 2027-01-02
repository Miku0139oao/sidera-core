//go:build with_quic

package httpclient

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/quic-go"
	"github.com/sagernet/quic-go/http3"
)

type blockingInnerTransport struct{}

func (blockingInnerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	<-request.Context().Done()
	return nil, request.Context().Err()
}
func (blockingInnerTransport) CloseIdleConnections() {}
func (blockingInnerTransport) Close() error          { return nil }

func TestHTTP3CallerCancellationDoesNotMarkBroken(t *testing.T) {
	for _, replayable := range []bool{true, false} {
		dialed := make(chan struct{}, 1)
		transport := &http3FallbackTransport{
			h3Transport: &http3.Transport{Dial: func(ctx context.Context, _ string, _ *tls.Config, _ *quic.Config) (*quic.Conn, error) {
				dialed <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			}},
			h2Fallback:    blockingInnerTransport{},
			fallbackDelay: time.Hour,
			broken:        make(map[string]http3BrokenEntry),
		}
		ctx, cancel := context.WithCancel(t.Context())
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.test/", nil)
		if err != nil {
			t.Fatal(err)
		}
		if !replayable {
			request.Body = io.NopCloser(strings.NewReader("once"))
		}
		go func() {
			<-dialed
			cancel()
		}()
		if _, err = transport.RoundTrip(request); err == nil {
			t.Fatal("canceled request succeeded")
		}
		if len(transport.broken) != 0 {
			t.Fatalf("caller cancellation disabled HTTP/3 (replayable %v)", replayable)
		}
	}
}
