package route

import (
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	R "github.com/Miku0139oao/sidera-core/route/rule"

	"github.com/stretchr/testify/require"
)

type stubActionRule struct {
	action adapter.RuleAction
}

func (r *stubActionRule) Match(*adapter.InboundContext) bool { return true }
func (r *stubActionRule) String() string                     { return "stub" }
func (r *stubActionRule) Start() error                       { return nil }
func (r *stubActionRule) Close() error                       { return nil }
func (r *stubActionRule) Type() string                       { return "stub" }
func (r *stubActionRule) Action() adapter.RuleAction         { return r.action }

type stubValidateOutboundManager struct {
	adapter.OutboundManager
	tags map[string]bool
}

func (m *stubValidateOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	return nil, m.tags[tag]
}

type stubValidateDNSTransportManager struct {
	adapter.DNSTransportManager
	tags map[string]bool
}

func (m *stubValidateDNSTransportManager) Transport(tag string) (adapter.DNSTransport, bool) {
	return nil, m.tags[tag]
}

func TestValidateRuleActions(t *testing.T) {
	t.Parallel()
	newRouter := func(rules []adapter.Rule, outbounds, servers map[string]bool) *Router {
		return &Router{
			rules:        rules,
			outbound:     &stubValidateOutboundManager{tags: outbounds},
			dnsTransport: &stubValidateDNSTransportManager{tags: servers},
		}
	}
	t.Run("unknown resolve server", func(t *testing.T) {
		t.Parallel()
		err := newRouter([]adapter.Rule{&stubActionRule{action: &R.RuleActionResolve{Server: "missing"}}}, nil, nil).ValidateRuleActions()
		require.ErrorContains(t, err, "rule[0]: DNS server not found: missing")
	})
	t.Run("implicit local resolve server", func(t *testing.T) {
		t.Parallel()
		err := newRouter([]adapter.Rule{&stubActionRule{action: &R.RuleActionResolve{Server: "local"}}}, nil, nil).ValidateRuleActions()
		require.NoError(t, err)
	})
	t.Run("existing resolve server", func(t *testing.T) {
		t.Parallel()
		err := newRouter([]adapter.Rule{&stubActionRule{action: &R.RuleActionResolve{Server: "remote"}}}, nil, map[string]bool{"remote": true}).ValidateRuleActions()
		require.NoError(t, err)
	})
	t.Run("unknown route outbound", func(t *testing.T) {
		t.Parallel()
		err := newRouter([]adapter.Rule{&stubActionRule{action: &R.RuleActionRoute{Outbound: "missing"}}}, nil, nil).ValidateRuleActions()
		require.ErrorContains(t, err, "rule[0]: outbound not found: missing")
	})
	t.Run("existing bypass outbound", func(t *testing.T) {
		t.Parallel()
		err := newRouter([]adapter.Rule{&stubActionRule{action: &R.RuleActionBypass{Outbound: "direct"}}}, map[string]bool{"direct": true}, nil).ValidateRuleActions()
		require.NoError(t, err)
	})
}
