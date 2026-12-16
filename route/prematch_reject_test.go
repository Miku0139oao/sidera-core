package route

import (
	"context"
	"net/netip"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	slog "github.com/Miku0139oao/sidera-core/log"
	R "github.com/Miku0139oao/sidera-core/route/rule"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func newPreMatchRejectTestRouter(actions ...adapter.RuleAction) *Router {
	rules := make([]adapter.Rule, 0, len(actions))
	for _, action := range actions {
		rules = append(rules, &preMatchBypassTestRule{action: action})
	}
	defaultOutbound := &preMatchBypassTestOutbound{
		tag:        "flow",
		flowAction: adapter.PreMatchFlow,
		networks:   []string{N.NetworkTCP, N.NetworkUDP, N.NetworkICMP},
	}
	return &Router{
		ctx:          context.Background(),
		logger:       slog.NewNOPFactory().Logger(),
		outbound:     &preMatchBypassTestOutboundManager{outbounds: map[string]adapter.Outbound{"flow": defaultOutbound}, defaultOutbound: defaultOutbound},
		dns:          legacyWrapperDNSRouter{},
		dnsTransport: legacyWrapperDNSTransportManager{},
		rules:        rules,
	}
}

func preMatchRejectICMPMetadata() adapter.InboundContext {
	return adapter.InboundContext{
		Network: N.NetworkICMP,
		Source: M.Socksaddr{
			Addr: netip.MustParseAddr("192.0.2.1"),
		},
		Destination: M.Socksaddr{
			Addr: netip.MustParseAddr("198.51.100.1"),
		},
	}
}

func TestPreMatchRejectReplyDoesNotRejectICMP(t *testing.T) {
	t.Parallel()
	router := newPreMatchRejectTestRouter(&R.RuleActionReject{Method: C.RuleActionRejectMethodReply})
	result := router.PreMatch(preMatchRejectICMPMetadata(), nil)
	require.Equal(t, adapter.PreMatchContinue, result.Action)
}

func TestPreMatchRejectMethodPreservedForOtherNetworks(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name     string
		method   string
		network  string
		expected adapter.PreMatchAction
	}{
		{
			name:     "icmp default",
			method:   C.RuleActionRejectMethodDefault,
			network:  N.NetworkICMP,
			expected: adapter.PreMatchReject,
		},
		{
			name:     "icmp drop",
			method:   C.RuleActionRejectMethodDrop,
			network:  N.NetworkICMP,
			expected: adapter.PreMatchDrop,
		},
		{
			name:     "tcp reply",
			method:   C.RuleActionRejectMethodReply,
			network:  N.NetworkTCP,
			expected: adapter.PreMatchReject,
		},
		{
			name:     "tcp default",
			method:   C.RuleActionRejectMethodDefault,
			network:  N.NetworkTCP,
			expected: adapter.PreMatchReject,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			router := newPreMatchRejectTestRouter(&R.RuleActionReject{Method: testCase.method})
			metadata := preMatchBypassIPMetadata()
			metadata.Network = testCase.network
			result := router.PreMatch(metadata, nil)
			require.Equal(t, testCase.expected, result.Action)
		})
	}
}
