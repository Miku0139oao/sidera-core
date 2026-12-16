package direct

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type stubPacketResolveDialer struct {
	dialer.ParallelInterfaceResolveDialer

	listenPacketCalled              bool
	listenPacketWithDestinationUsed bool
	destination                     netip.Addr
	conn                            net.PacketConn
}

func (d *stubPacketResolveDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	d.listenPacketCalled = true
	return d.conn, nil
}

func (d *stubPacketResolveDialer) ListenPacketWithDestination(ctx context.Context, destination M.Socksaddr) (net.PacketConn, netip.Addr, error) {
	d.listenPacketWithDestinationUsed = true
	return d.conn, d.destination, nil
}

func (d *stubPacketResolveDialer) QueryOptions() adapter.DNSQueryOptions {
	return adapter.DNSQueryOptions{}
}

func newTestPacketOutbound(t *testing.T, packetDialer dialer.ParallelInterfaceResolveDialer) *Outbound {
	t.Helper()
	return &Outbound{
		Adapter:        outbound.NewAdapterWithDialerOptions(C.TypeDirect, "direct", []string{N.NetworkTCP, N.NetworkUDP, N.NetworkICMP}, option.DialerOptions{}),
		ctx:            context.Background(),
		logger:         logger.NOP(),
		dialer:         packetDialer,
		domainStrategy: C.DomainStrategyAsIS,
	}
}

func TestDirectListenPacketWithDestinationUnmappingEnabled(t *testing.T) {
	t.Parallel()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	stub := &stubPacketResolveDialer{conn: conn, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{UDPDisableDomainUnmapping: true})

	gotConn, gotAddress, err := outbound.ListenPacketWithDestination(ctx, M.ParseSocksaddr("example.com:53"))
	require.NoError(t, err)
	require.Same(t, conn, gotConn)
	require.Equal(t, destinationAddress, gotAddress)
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
}

func TestDirectListenPacketWithDestinationUnmappingDisabled(t *testing.T) {
	t.Parallel()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	stub := &stubPacketResolveDialer{conn: conn, destination: netip.MustParseAddr("127.0.0.1")}
	outbound := newTestPacketOutbound(t, stub)

	gotConn, gotAddress, err := outbound.ListenPacketWithDestination(context.Background(), M.ParseSocksaddr("example.com:53"))
	require.NoError(t, err)
	require.Same(t, conn, gotConn)
	require.False(t, gotAddress.IsValid())
	require.True(t, stub.listenPacketCalled)
	require.False(t, stub.listenPacketWithDestinationUsed)
}

func TestDirectListenPacketWithDestinationRejectsLoopback(t *testing.T) {
	t.Parallel()
	stub := &stubPacketResolveDialer{destination: netip.MustParseAddr("10.0.0.1")}
	outbound := newTestPacketOutbound(t, stub)
	outbound.myAddresses.Store([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{UDPDisableDomainUnmapping: true})

	conn, gotAddress, err := outbound.ListenPacketWithDestination(ctx, M.SocksaddrFrom(netip.MustParseAddr("10.0.0.1"), 53))
	require.ErrorContains(t, err, "loopback connection to TUN range")
	require.Nil(t, conn)
	require.False(t, gotAddress.IsValid())
	require.False(t, stub.listenPacketCalled)
	require.False(t, stub.listenPacketWithDestinationUsed)
}
