package fakeip

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"testing"

	"github.com/sagernet/sing/common/logger"

	mDNS "github.com/miekg/dns"
)

func newTestTransport(t *testing.T) *Transport {
	t.Helper()
	store, err := NewStore(context.Background(), logger.NOP(), netip.MustParsePrefix("198.18.0.0/15"), netip.Prefix{})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return &Transport{
		store:        store,
		inet4Enabled: true,
		inet6Enabled: false,
	}
}

func fakeIPQuery(name string) *mDNS.Msg {
	return &mDNS.Msg{
		MsgHdr: mDNS.MsgHdr{Id: 1},
		Question: []mDNS.Question{{
			Name:  name,
			Qtype: mDNS.TypeA,
		}},
	}
}

func TestExchangeRejectsOversizedDomain(t *testing.T) {
	transport := newTestTransport(t)
	// FqdnToDomain strips the trailing dot, so the resulting domain is 256 bytes.
	name := strings.Repeat("a", 256) + "."
	_, err := transport.Exchange(context.Background(), fakeIPQuery(name))
	if err == nil {
		t.Fatal("expected error for domain longer than 255 bytes")
	}
}

func TestExchangeAcceptsMaximumLengthDomain(t *testing.T) {
	transport := newTestTransport(t)
	// Exactly 255 bytes after FqdnToDomain strips the trailing dot.
	name := strings.Repeat("a", 255) + "."
	response, err := transport.Exchange(context.Background(), fakeIPQuery(name))
	if err != nil {
		t.Fatalf("expected domain of exactly 255 bytes to be accepted: %v", err)
	}
	if response == nil || len(response.Answer) != 1 {
		t.Fatal("expected a fakeip answer")
	}
}

func TestNewStoreRejectsSmallRanges(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"198.18.0.0/31", "198.18.0.0/32", "fc00::/127", "fc00::/128"} {
		parsed := netip.MustParsePrefix(prefix)
		var inet4Range, inet6Range netip.Prefix
		if parsed.Addr().Is4() {
			inet4Range = parsed
		} else {
			inet6Range = parsed
		}
		store, err := NewStore(context.Background(), logger.NOP(), inet4Range, inet6Range)
		if err == nil || store != nil {
			t.Fatalf("range %s was accepted", prefix)
		}
	}
	store, err := NewStore(context.Background(), logger.NOP(), netip.MustParsePrefix("198.18.0.0/30"), netip.MustParsePrefix("fc00::/126"))
	if err != nil || store == nil {
		t.Fatalf("minimum range rejected: %v", err)
	}
}

func TestStoreConcurrentCreateAndReset(t *testing.T) {
	t.Parallel()
	store, err := NewStore(context.Background(), logger.NOP(), netip.MustParsePrefix("198.18.0.0/15"), netip.Prefix{})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var group sync.WaitGroup
	for worker := range 4 {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			for index := range 100 {
				_, createErr := store.Create(fmt.Sprintf("worker-%d-%d.example", worker, index), false)
				if createErr != nil {
					t.Errorf("Create failed: %v", createErr)
					return
				}
			}
		}(worker)
	}
	group.Add(1)
	go func() {
		defer group.Done()
		for range 50 {
			if resetErr := store.Reset(); resetErr != nil {
				t.Errorf("Reset failed: %v", resetErr)
				return
			}
		}
	}()
	group.Wait()
}
