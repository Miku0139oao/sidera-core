package route

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	slog "github.com/Miku0139oao/sidera-core/log"
	R "github.com/Miku0139oao/sidera-core/route/rule"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing-tun/gtcpip/header"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type preMatchBypassTestOutbound struct {
	adapter.Outbound
	tag        string
	flowAction adapter.PreMatchAction
	networks   []string
}

func (o *preMatchBypassTestOutbound) Type() string           { return "bypass-test" }
func (o *preMatchBypassTestOutbound) Tag() string            { return o.tag }
func (o *preMatchBypassTestOutbound) Network() []string      { return o.networks }
func (o *preMatchBypassTestOutbound) Dependencies() []string { return nil }
func (o *preMatchBypassTestOutbound) PortAddresses() (netip.Addr, netip.Addr) {
	return netip.Addr{}, netip.Addr{}
}
func (o *preMatchBypassTestOutbound) PortMTU() uint32               { return 1500 }
func (o *preMatchBypassTestOutbound) AttachReturn(tun.Return) error { return nil }
func (o *preMatchBypassTestOutbound) DetachReturn(tun.Return) error { return nil }
func (o *preMatchBypassTestOutbound) WritePackets([][]byte) error   { return nil }
func (o *preMatchBypassTestOutbound) PreMatchFlow(string, netip.Addr) adapter.PreMatchAction {
	return o.flowAction
}

type preMatchBypassTestOutboundManager struct {
	adapter.OutboundManager
	outbounds       map[string]adapter.Outbound
	defaultOutbound adapter.Outbound
}

func (m *preMatchBypassTestOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	outbound, loaded := m.outbounds[tag]
	return outbound, loaded
}

func (m *preMatchBypassTestOutboundManager) Default() adapter.Outbound {
	return m.defaultOutbound
}

type preMatchBypassTestRule struct {
	action adapter.RuleAction
}

func (r *preMatchBypassTestRule) Match(*adapter.InboundContext) bool { return true }
func (r *preMatchBypassTestRule) String() string                     { return "bypass-test" }
func (r *preMatchBypassTestRule) Type() string                       { return "bypass-test" }
func (r *preMatchBypassTestRule) Action() adapter.RuleAction         { return r.action }
func (r *preMatchBypassTestRule) Start() error                       { return nil }
func (r *preMatchBypassTestRule) Close() error                       { return nil }

func newPreMatchBypassTestRouter(action *R.RuleActionBypass, outbounds map[string]adapter.Outbound, defaultOutbound adapter.Outbound) *Router {
	return &Router{
		ctx:          context.Background(),
		logger:       slog.NewNOPFactory().Logger(),
		outbound:     &preMatchBypassTestOutboundManager{outbounds: outbounds, defaultOutbound: defaultOutbound},
		dns:          legacyWrapperDNSRouter{},
		dnsTransport: legacyWrapperDNSTransportManager{},
		rules:        []adapter.Rule{&preMatchBypassTestRule{action: action}},
	}
}

func preMatchBypassIPMetadata() adapter.InboundContext {
	return adapter.InboundContext{
		Network: N.NetworkUDP,
		Source: M.Socksaddr{
			Addr: netip.MustParseAddr("192.0.2.1"),
			Port: 12345,
		},
		Destination: M.Socksaddr{
			Addr: netip.MustParseAddr("198.51.100.1"),
			Port: 443,
		},
	}
}

func TestPreMatchBypassWithOutboundOnIPDestination(t *testing.T) {
	t.Parallel()
	flowOutbound := &preMatchBypassTestOutbound{
		tag:        "flow",
		flowAction: adapter.PreMatchFlow,
		networks:   []string{N.NetworkTCP, N.NetworkUDP},
	}
	router := newPreMatchBypassTestRouter(&R.RuleActionBypass{
		Outbound: "flow",
		RuleActionRouteOptions: R.RuleActionRouteOptions{
			UDPTimeout: 5 * time.Second,
		},
	}, map[string]adapter.Outbound{"flow": flowOutbound}, flowOutbound)
	result := router.PreMatch(preMatchBypassIPMetadata(), nil)
	require.Equal(t, adapter.PreMatchBypass, result.Action)
	require.Equal(t, flowOutbound, result.Outbound)
	require.Equal(t, 5*time.Second, result.UDPTimeout)
	require.NotNil(t, result.NewTracker)

	verdict := adapter.JudgeFlow(router, "tun-in", "tun", uint8(header.UDPProtocolNumber), netip.MustParseAddrPort("192.0.2.1:12345"), netip.MustParseAddrPort("198.51.100.1:443"), nil)
	require.Equal(t, tun.ActionBypass, verdict.Action)
	require.Equal(t, flowOutbound, verdict.Port)
	require.Equal(t, 5*time.Second, verdict.UDPTimeout)
	require.NotNil(t, verdict.NewTracker)
}

func TestPreMatchBypassWithOutboundOnDomainDestination(t *testing.T) {
	t.Parallel()
	flowOutbound := &preMatchBypassTestOutbound{
		tag:        "flow",
		flowAction: adapter.PreMatchFlow,
		networks:   []string{N.NetworkTCP, N.NetworkUDP},
	}
	router := newPreMatchBypassTestRouter(&R.RuleActionBypass{Outbound: "flow"}, map[string]adapter.Outbound{"flow": flowOutbound}, flowOutbound)
	resolved := netip.MustParseAddr("2001:db8::1")
	metadata := adapter.InboundContext{
		Network: N.NetworkUDP,
		Source: M.Socksaddr{
			Addr: netip.MustParseAddr("192.0.2.1"),
			Port: 12345,
		},
		Destination: M.Socksaddr{
			Fqdn: "example.com",
			Port: 443,
		},
		FakeIP:               true,
		DestinationAddresses: []netip.Addr{resolved},
	}
	result := router.PreMatch(metadata, nil)
	require.Equal(t, adapter.PreMatchFlow, result.Action)
	require.Equal(t, flowOutbound, result.Outbound)
	require.Equal(t, netip.AddrPortFrom(resolved, 443), result.Destination)
}

func TestPreMatchBypassWithOutboundOnOverriddenDestination(t *testing.T) {
	t.Parallel()
	flowOutbound := &preMatchBypassTestOutbound{
		tag:        "flow",
		flowAction: adapter.PreMatchFlow,
		networks:   []string{N.NetworkTCP, N.NetworkUDP},
	}
	router := newPreMatchBypassTestRouter(&R.RuleActionBypass{
		Outbound: "flow",
		RuleActionRouteOptions: R.RuleActionRouteOptions{
			OverrideAddress: M.Socksaddr{Addr: netip.MustParseAddr("203.0.113.9")},
		},
	}, map[string]adapter.Outbound{"flow": flowOutbound}, flowOutbound)
	result := router.PreMatch(preMatchBypassIPMetadata(), nil)
	require.Equal(t, adapter.PreMatchFlow, result.Action)
	require.Equal(t, flowOutbound, result.Outbound)
	require.Equal(t, netip.MustParseAddrPort("203.0.113.9:443"), result.Destination)
}

func TestPreMatchBypassWithoutOutboundUnchanged(t *testing.T) {
	t.Parallel()
	router := newPreMatchBypassTestRouter(&R.RuleActionBypass{}, map[string]adapter.Outbound{}, nil)
	result := router.PreMatch(preMatchBypassIPMetadata(), nil)
	require.Equal(t, adapter.PreMatchBypass, result.Action)
	require.Nil(t, result.Outbound)
	verdict := adapter.JudgeFlow(router, "tun-in", "tun", uint8(header.UDPProtocolNumber), netip.MustParseAddrPort("192.0.2.1:12345"), netip.MustParseAddrPort("198.51.100.1:443"), nil)
	require.Equal(t, tun.ActionBypass, verdict.Action)
	require.Nil(t, verdict.Port)
	domainMetadata := preMatchBypassIPMetadata()
	domainMetadata.Destination = M.Socksaddr{Fqdn: "example.com", Port: 443}
	domainResult := router.PreMatch(domainMetadata, nil)
	require.Equal(t, adapter.PreMatchContinue, domainResult.Action)
}

func TestPreMatchBypassWithOutboundFallsBackToBareBypass(t *testing.T) {
	t.Parallel()
	flowOutbound := &preMatchBypassTestOutbound{
		tag:        "flow",
		flowAction: adapter.PreMatchReject,
		networks:   []string{N.NetworkTCP, N.NetworkUDP},
	}
	router := newPreMatchBypassTestRouter(&R.RuleActionBypass{Outbound: "flow"}, map[string]adapter.Outbound{"flow": flowOutbound}, flowOutbound)
	result := router.PreMatch(preMatchBypassIPMetadata(), nil)
	require.Equal(t, adapter.PreMatchBypass, result.Action)
	require.Nil(t, result.Outbound)
	require.Nil(t, result.NewTracker)
	verdict := adapter.JudgeFlow(router, "tun-in", "tun", uint8(header.UDPProtocolNumber), netip.MustParseAddrPort("192.0.2.1:12345"), netip.MustParseAddrPort("198.51.100.1:443"), nil)
	require.Equal(t, tun.ActionBypass, verdict.Action)
	require.Nil(t, verdict.Port)
	require.Zero(t, verdict.UDPTimeout)
	require.Nil(t, verdict.NewTracker)
}
