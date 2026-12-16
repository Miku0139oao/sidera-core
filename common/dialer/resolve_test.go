package dialer

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

type stubDNSRouter struct {
	adapter.DNSRouter
	addresses []netip.Addr
	err       error
	lookups   int
	fqdn      string
}

func (r *stubDNSRouter) Lookup(ctx context.Context, domain string, options adapter.DNSQueryOptions) ([]netip.Addr, error) {
	r.lookups++
	r.fqdn = domain
	if r.err != nil {
		return nil, r.err
	}
	return r.addresses, nil
}

type stubPacketDialer struct {
	conns        []net.PacketConn
	destinations []M.Socksaddr
}

func (d *stubPacketDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return nil, E.New("unexpected DialContext")
}

func (d *stubPacketDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	d.destinations = append(d.destinations, destination)
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	d.conns = append(d.conns, conn)
	return conn, nil
}

func newTestResolveDialer(t *testing.T, router adapter.DNSRouter) (*resolveDialer, *stubPacketDialer) {
	t.Helper()
	dial := &stubPacketDialer{}
	t.Cleanup(func() {
		for _, conn := range dial.conns {
			_ = conn.Close()
		}
	})
	return &resolveDialer{
		dialer: dial,
		router: router,
	}, dial
}

func TestResolveDialerListenPacketWithDestinationIP(t *testing.T) {
	t.Parallel()
	resolveDialer, dial := newTestResolveDialer(t, &stubDNSRouter{})
	destination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 3478)
	conn, destinationAddress, err := resolveDialer.ListenPacketWithDestination(context.Background(), destination)
	require.NoError(t, err)
	require.NotNil(t, conn)
	require.False(t, destinationAddress.IsValid())
	require.Len(t, dial.conns, 1)
	require.Same(t, dial.conns[0], conn)
	require.Equal(t, []M.Socksaddr{destination}, dial.destinations)
}

func TestResolveDialerListenPacketWithDestinationDomain(t *testing.T) {
	t.Parallel()
	router := &stubDNSRouter{addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}
	resolveDialer, dial := newTestResolveDialer(t, router)
	destination := M.ParseSocksaddr("example.com:3478")
	conn, destinationAddress, err := resolveDialer.ListenPacketWithDestination(context.Background(), destination)
	require.NoError(t, err)
	require.NotNil(t, conn)
	require.Equal(t, netip.MustParseAddr("127.0.0.1"), destinationAddress)
	require.Equal(t, 1, router.lookups)
	require.Equal(t, "example.com", router.fqdn)
	require.Equal(t, []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 3478)}, dial.destinations)
}

func TestResolveDialerListenPacketWithDestinationLookupError(t *testing.T) {
	t.Parallel()
	router := &stubDNSRouter{err: E.New("lookup failed")}
	resolveDialer, dial := newTestResolveDialer(t, router)
	conn, destinationAddress, err := resolveDialer.ListenPacketWithDestination(context.Background(), M.ParseSocksaddr("example.com:3478"))
	require.ErrorContains(t, err, "lookup failed")
	require.Nil(t, conn)
	require.False(t, destinationAddress.IsValid())
	require.Empty(t, dial.destinations)
}

func TestResolveDialerListenPacketWrapsOnlyResolvedDestination(t *testing.T) {
	t.Parallel()
	router := &stubDNSRouter{addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}
	resolveDialer, dial := newTestResolveDialer(t, router)

	ipConn, err := resolveDialer.ListenPacket(context.Background(), M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 3478))
	require.NoError(t, err)
	_, isNAT := ipConn.(bufio.NATPacketConn)
	require.False(t, isNAT)
	require.Same(t, dial.conns[0], ipConn)

	domainConn, err := resolveDialer.ListenPacket(context.Background(), M.ParseSocksaddr("example.com:3478"))
	require.NoError(t, err)
	_, isNAT = domainConn.(bufio.NATPacketConn)
	require.True(t, isNAT)
}
