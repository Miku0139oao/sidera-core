package direct

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLinkLocalDestinationsAreNotTUNLoopback(t *testing.T) {
	dialer := &Outbound{}
	dialer.myAddresses.Store(appendMyAddresses(nil, []netip.Prefix{
		netip.MustParsePrefix("fe80::1/64"),
		netip.MustParsePrefix("2001:db8::1/64"),
	}))
	require.False(t, dialer.isMyLoopbackAddress(netip.MustParseAddr("fe80::1")))
	require.False(t, dialer.isMyLoopbackAddress(netip.MustParseAddr("fe80::2")))
	require.False(t, dialer.isMyLoopbackAddress(netip.MustParseAddr("2001:db8::1")))
	require.True(t, dialer.isMyLoopbackAddress(netip.MustParseAddr("2001:db8::2")))
}
