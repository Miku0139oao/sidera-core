package tun

import (
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
	stun "github.com/sagernet/sing-tun"

	"github.com/stretchr/testify/require"
	"go4.org/netipx"
)

// prefixReadingAutoRedirect reads the address sets while it is updated, like
// auto-redirect does on Android.
type prefixReadingAutoRedirect struct {
	tunLifecycleAutoRedirect
	inbound *Inbound
	include []netip.Prefix
	exclude []netip.Prefix
}

func (r *prefixReadingAutoRedirect) UpdateRouteAddressSet() error {
	var err error
	r.include, r.exclude, err = r.inbound.routeAddressSetPrefixes()
	return err
}

func TestAutoRedirectAppliesRouteAddressSets(t *testing.T) {
	dnsAddress := netip.MustParseAddr("172.19.0.2")
	routeSet := newTUNLifecycleRuleSet(t, "route", "192.0.2.0/24")
	excludeSet := newTUNLifecycleRuleSet(t, "exclude", "192.0.2.128/25")
	inbound := &Inbound{
		logger:              log.NewNOPFactory().NewLogger("tun-test"),
		dnsHijackAddress:    []netip.Addr{dnsAddress},
		routeRuleSet:        []adapter.RuleSet{routeSet},
		routeExcludeRuleSet: []adapter.RuleSet{excludeSet},
	}
	autoRedirect := &prefixReadingAutoRedirect{inbound: inbound}
	inbound.autoRedirect = autoRedirect
	inbound.acquireRouteRuleSets()
	judge := func(address string) stun.FlowAction {
		return (*autoRedirectHandler)(inbound).JudgeFlow(6, netip.MustParseAddrPort("10.0.0.2:1000"), netip.AddrPortFrom(netip.MustParseAddr(address), 443), nil).Action
	}
	require.Equal(t, stun.ActionBypass, judge("192.0.2.200"), "excluded destination")
	require.Equal(t, stun.ActionBypass, judge("198.51.100.1"), "destination that is not included")
	require.Equal(t, stun.ActionBypass, judge("2001:db8::1"), "destination that is not included")
	require.Equal(t, stun.ActionAccept, judge(dnsAddress.String()), "the DNS address is always handled")
	addressSets := inbound.redirectAddressSets.Load()
	require.False(t, addressSets.bypass(netip.MustParseAddr("192.0.2.1")))
	require.False(t, addressSets.bypass(netip.MustParseAddr("::ffff:192.0.2.1")))

	// An updated rule-set replaces the addresses without blocking.
	updated := newTUNLifecycleRuleSet(t, "updated", "192.0.2.1/32")
	excludeSet.ipSets = append([]*netipx.IPSet(nil), updated.ipSets...)
	done := make(chan struct{})
	go func() {
		defer close(done)
		excludeSet.fire()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("rule-set update deadlocked")
	}
	require.Equal(t, stun.ActionBypass, judge("192.0.2.1"))
	require.False(t, inbound.redirectAddressSets.Load().bypass(netip.MustParseAddr("192.0.2.200")))
	require.Equal(t, []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}, autoRedirect.include)
	require.Equal(t, []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32")}, autoRedirect.exclude)

	require.NoError(t, inbound.Close())
	require.Nil(t, inbound.redirectAddressSets.Load())
}
