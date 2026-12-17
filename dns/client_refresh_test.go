package dns

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/logger"

	mDNS "github.com/miekg/dns"
)

type clientTestRDRC struct {
	saved atomic.Bool
	saves atomic.Int32
}

func (r *clientTestRDRC) LoadRDRC(string, string, uint16) bool {
	return r.saved.Load()
}

func (r *clientTestRDRC) SaveRDRC(string, string, uint16) error {
	r.saved.Store(true)
	r.saves.Add(1)
	return nil
}

func (r *clientTestRDRC) SaveRDRCAsync(string, string, uint16, logger.Logger) {
	r.saved.Store(true)
	r.saves.Add(1)
}

func TestBackgroundRefreshDoesNotPoisonRDRC(t *testing.T) {
	rdrc := &clientTestRDRC{}
	transport := &clientTestTransport{response: func(message *mDNS.Msg) *mDNS.Msg {
		return testAResponse(message, 300)
	}}
	client := NewClient(ClientOptions{
		Context:           context.Background(),
		OptimisticTimeout: time.Hour,
		RDRC:              func() adapter.RDRCStore { return rdrc },
	})
	options := adapter.DNSQueryOptions{}
	message := testAQuery()
	key := client.cacheKey(transport, message, message.Question[0], options)
	client.cache.AddWithLifetime(key, testAResponse(message, 300), -time.Minute)

	reject := func(*mDNS.Msg) bool { return false }
	if _, err := client.Exchange(context.Background(), transport, message, options, reject); !errors.Is(err, ErrResponseRejectedCached) {
		t.Fatalf("cached exchange error = %v, want %v", err, ErrResponseRejectedCached)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		response, _, stale := client.loadResponse(key)
		if response != nil && !stale {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background refresh did not store the refreshed response")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if saves := rdrc.saves.Load(); saves != 0 {
		t.Fatalf("background refresh saved %d RDRC rejections, want 0", saves)
	}
	if calls := transport.calls.Load(); calls != 1 {
		t.Fatalf("upstream calls after refresh = %d, want 1", calls)
	}

	response, err := client.Exchange(context.Background(), transport, testAQuery(), options, func(*mDNS.Msg) bool { return true })
	if err != nil {
		t.Fatalf("foreground exchange after refresh failed: %v", err)
	}
	if response == nil {
		t.Fatal("foreground exchange returned no response")
	}
	if calls := transport.calls.Load(); calls != 1 {
		t.Fatalf("foreground exchange re-queried upstream: calls = %d", calls)
	}
}
