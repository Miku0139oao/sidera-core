package route

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	slog "github.com/Miku0139oao/sidera-core/log"
	R "github.com/Miku0139oao/sidera-core/route/rule"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type legacyWrapperRejectRule struct {
	action adapter.RuleAction
}

func (r *legacyWrapperRejectRule) Match(*adapter.InboundContext) bool { return true }
func (r *legacyWrapperRejectRule) String() string                     { return "legacy-wrapper-reject" }
func (r *legacyWrapperRejectRule) Start() error                       { return nil }
func (r *legacyWrapperRejectRule) Close() error                       { return nil }
func (r *legacyWrapperRejectRule) Type() string                       { return C.RuleActionTypeReject }
func (r *legacyWrapperRejectRule) Action() adapter.RuleAction         { return r.action }

type legacyWrapperDNSRouter struct {
	adapter.DNSRouter
}

func (legacyWrapperDNSRouter) LookupReverseMapping(netip.Addr) (string, bool) {
	return "", false
}

type legacyWrapperDNSTransportManager struct {
	adapter.DNSTransportManager
}

func (legacyWrapperDNSTransportManager) FakeIP() adapter.FakeIPTransport {
	return nil
}

type legacyWrapperInboundManager struct {
	adapter.InboundManager
	inbound adapter.Inbound
}

func (m *legacyWrapperInboundManager) Get(string) (adapter.Inbound, bool) {
	return m.inbound, true
}

type legacyWrapperTCPInbound struct {
	adapter.Inbound
	handshakeCh chan N.CloseHandlerFunc
}

func (i *legacyWrapperTCPInbound) NewConnection(_ context.Context, _ net.Conn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	i.handshakeCh <- onClose
}

type legacyWrapperUDPInbound struct {
	adapter.Inbound
	handshakeCh chan N.CloseHandlerFunc
}

func (i *legacyWrapperUDPInbound) NewPacketConnection(_ context.Context, _ N.PacketConn, _ adapter.InboundContext, onClose N.CloseHandlerFunc) {
	i.handshakeCh <- onClose
}

func newLegacyWrapperTestRouter(rules []adapter.Rule, inbound adapter.InboundManager) (*Router, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	return &Router{
		ctx:          ctx,
		logger:       slog.NewNOPFactory().Logger(),
		inbound:      inbound,
		dns:          legacyWrapperDNSRouter{},
		dnsTransport: legacyWrapperDNSTransportManager{},
		rules:        rules,
	}, cancel
}

func legacyWrapperTargetMetadata() adapter.InboundContext {
	return adapter.InboundContext{
		Network: N.NetworkTCP,
		Destination: M.Socksaddr{
			Addr: netip.MustParseAddr("127.0.0.1"),
			Port: 80,
		},
	}
}

func TestRouteConnectionLegacyWrapperReturnsOnRoutingError(t *testing.T) {
	t.Parallel()
	router, cancel := newLegacyWrapperTestRouter([]adapter.Rule{
		&legacyWrapperRejectRule{action: &R.RuleActionReject{Method: C.RuleActionRejectMethodDefault}},
	}, nil)
	defer cancel()
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()
	result := make(chan error, 1)
	go func() {
		result <- router.RouteConnection(context.Background(), serverConn, legacyWrapperTargetMetadata())
	}()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("RouteConnection did not return after routing error")
	}
	require.NoError(t, router.ctx.Err())
	_, writeErr := serverConn.Write([]byte("x"))
	require.Error(t, writeErr)
}

func TestRoutePacketConnectionLegacyWrapperReturnsOnRoutingError(t *testing.T) {
	t.Parallel()
	router, cancel := newLegacyWrapperTestRouter([]adapter.Rule{
		&legacyWrapperRejectRule{action: &R.RuleActionReject{Method: C.RuleActionRejectMethodDefault}},
	}, nil)
	defer cancel()
	conn := newSniffTestPacketConn(0, 0, nil)
	result := make(chan error, 1)
	go func() {
		result <- router.RoutePacketConnection(context.Background(), conn, legacyWrapperTargetMetadata())
	}()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("RoutePacketConnection blocked after routing error")
	}
	require.NoError(t, router.ctx.Err())
	select {
	case <-conn.closed:
	default:
		t.Fatal("packet conn was not closed")
	}
}

func legacyWrapperDetourMetadata() adapter.InboundContext {
	return adapter.InboundContext{
		Inbound:       "original",
		InboundDetour: "detour", //nolint:staticcheck
	}
}

func TestRouteConnectionLegacyWrapperWaitsForOnClose(t *testing.T) {
	t.Parallel()
	injectable := &legacyWrapperTCPInbound{handshakeCh: make(chan N.CloseHandlerFunc, 1)}
	router, cancel := newLegacyWrapperTestRouter(nil, &legacyWrapperInboundManager{inbound: injectable})
	defer cancel()
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	result := make(chan error, 1)
	go func() {
		result <- router.RouteConnection(context.Background(), serverConn, legacyWrapperDetourMetadata())
	}()
	var onClose N.CloseHandlerFunc
	select {
	case onClose = <-injectable.handshakeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("routing did not reach inbound detour")
	}
	select {
	case err := <-result:
		t.Fatalf("RouteConnection returned before onClose: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	onClose(nil)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("RouteConnection did not return after onClose")
	}
	require.NoError(t, router.ctx.Err())
}

func TestRoutePacketConnectionLegacyWrapperWaitsForOnClose(t *testing.T) {
	t.Parallel()
	injectable := &legacyWrapperUDPInbound{handshakeCh: make(chan N.CloseHandlerFunc, 1)}
	router, cancel := newLegacyWrapperTestRouter(nil, &legacyWrapperInboundManager{inbound: injectable})
	defer cancel()
	conn := newSniffTestPacketConn(0, 0, nil)
	result := make(chan error, 1)
	go func() {
		result <- router.RoutePacketConnection(context.Background(), conn, legacyWrapperDetourMetadata())
	}()
	var onClose N.CloseHandlerFunc
	select {
	case onClose = <-injectable.handshakeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("routing did not reach inbound detour")
	}
	select {
	case err := <-result:
		t.Fatalf("RoutePacketConnection returned before onClose: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	onClose(nil)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("RoutePacketConnection did not return after onClose")
	}
	require.NoError(t, router.ctx.Err())
}
