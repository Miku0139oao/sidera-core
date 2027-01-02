package ccm

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/log"
)

type blockingRefreshTransport struct {
	calls   atomic.Int32
	entered chan struct{}
	once    sync.Once
}

func (t *blockingRefreshTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	t.calls.Add(1)
	t.once.Do(func() { close(t.entered) })
	<-request.Context().Done()
	return nil, context.Cause(request.Context())
}

func TestCloseCancelsSingleRefreshAndAllWaiters(t *testing.T) {
	transport := &blockingRefreshTransport{entered: make(chan struct{})}
	refreshCtx, refreshCancel := context.WithCancel(t.Context())
	service := &Service{
		ctx: t.Context(), logger: log.NewNOPFactory().Logger(),
		httpClient:  &http.Client{Transport: transport},
		credentials: &oauthCredentials{AccessToken: "old", RefreshToken: "refresh", ExpiresAt: time.Now().Add(-time.Minute).UnixMilli()},
		refreshCtx:  refreshCtx, refreshCancel: refreshCancel,
	}
	const waiterCount = 64
	results := make(chan error, waiterCount)
	for range waiterCount {
		go func() {
			_, err := service.getAccessToken(t.Context())
			results <- err
		}()
	}
	select {
	case <-transport.entered:
	case <-time.After(time.Second):
		t.Fatal("refresh request did not start")
	}
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	for range waiterCount {
		select {
		case err := <-results:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter error = %v, want context.Canceled", err)
			}
		case <-time.After(time.Second):
			t.Fatal("refresh waiter was not released")
		}
	}
	if calls := transport.calls.Load(); calls != 1 {
		t.Fatalf("refresh requests = %d, want 1", calls)
	}
}

type roundTripperFunc func(request *http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestRefreshPersistsRotatedTokenWhenClosing(t *testing.T) {
	refreshCtx, refreshCancel := context.WithCancel(t.Context())
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	service := &Service{
		ctx: t.Context(), logger: log.NewNOPFactory().Logger(),
		httpClient: &http.Client{Transport: roundTripperFunc(func(request *http.Request) (*http.Response, error) {
			// The server rotated the token just before the service closes.
			refreshCancel()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(`{"access_token":"new","refresh_token":"rotated","expires_in":3600}`)),
				Request:    request,
			}, nil
		})},
		credentials:    &oauthCredentials{AccessToken: "old", RefreshToken: "refresh", ExpiresAt: 1},
		credentialPath: credentialPath,
		refreshCtx:     refreshCtx, refreshCancel: refreshCancel,
	}
	_, err := service.refreshAccessToken()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("refresh error = %v, want context.Canceled", err)
	}
	content, err := os.ReadFile(credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(content), "rotated") {
		t.Fatalf("rotated refresh token was not persisted: %s", content)
	}
}
