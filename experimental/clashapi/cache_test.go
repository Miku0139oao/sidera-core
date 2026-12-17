package clashapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/dns/transport/fakeip"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/service"
)

type fakeTransportManager struct {
	adapter.DNSTransportManager
	transports []adapter.DNSTransport
}

func (m *fakeTransportManager) Transports() []adapter.DNSTransport {
	return m.transports
}

func TestFlushFakeipResetsInMemoryTransport(t *testing.T) {
	ctx := context.Background()
	inet4Range := badoption.Prefix(netip.MustParsePrefix("198.18.0.0/15"))
	transport, err := fakeip.NewTransport(ctx, log.NewNOPFactory().Logger(), "fake", option.FakeIPDNSServerOptions{Inet4Range: &inet4Range})
	if err != nil {
		t.Fatal(err)
	}
	if err = transport.Start(adapter.StartStateStart); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	store := transport.(adapter.FakeIPTransport).Store()
	address, err := store.Create("flush.example", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, loaded := store.Lookup(address); !loaded {
		t.Fatal("fakeip entry was not stored")
	}
	ctx = service.ContextWith[adapter.DNSTransportManager](ctx, &fakeTransportManager{transports: []adapter.DNSTransport{transport}})
	request := httptest.NewRequest(http.MethodPost, "/cache/fakeip/flush", nil)
	response := httptest.NewRecorder()
	flushFakeip(ctx)(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNoContent)
	}
	if _, loaded := store.Lookup(address); loaded {
		t.Fatal("fakeip store was not reset")
	}
}
