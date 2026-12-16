package direct

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	"github.com/Miku0139oao/sidera-core/common/iponly"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type stubPacketResolveDialer struct {
	dialer.ParallelInterfaceResolveDialer

	listenPacketCalled              bool
	listenPacketWithDestinationUsed bool
	listenSerialNetworkPacketCalled bool
	listenErr                       error
	destination                     netip.Addr
	conn                            net.PacketConn
}

var (
	_ dialer.ParallelInterfaceResolveDialer = (*stubPacketResolveDialer)(nil)
	_ dialer.ParallelNetworkDialer          = (*stubPacketResolveDialer)(nil)
)

func (d *stubPacketResolveDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	d.listenPacketCalled = true
	return d.conn, nil
}

func (d *stubPacketResolveDialer) ListenPacketWithDestination(ctx context.Context, destination M.Socksaddr) (net.PacketConn, netip.Addr, error) {
	d.listenPacketWithDestinationUsed = true
	if d.listenErr != nil {
		return nil, netip.Addr{}, d.listenErr
	}
	return d.conn, d.destination, nil
}

func (d *stubPacketResolveDialer) DialParallelNetwork(ctx context.Context, network string, destination M.Socksaddr, destinationAddresses []netip.Addr, networkStrategy *C.NetworkStrategy, networkType []C.InterfaceType, fallbackNetworkType []C.InterfaceType, fallbackDelay time.Duration) (net.Conn, error) {
	return nil, errors.New("unexpected DialParallelNetwork")
}

func (d *stubPacketResolveDialer) ListenSerialNetworkPacket(ctx context.Context, destination M.Socksaddr, destinationAddresses []netip.Addr, networkStrategy *C.NetworkStrategy, networkType []C.InterfaceType, fallbackNetworkType []C.InterfaceType, fallbackDelay time.Duration) (net.PacketConn, netip.Addr, error) {
	d.listenSerialNetworkPacketCalled = true
	return d.conn, d.destination, nil
}

func (d *stubPacketResolveDialer) QueryOptions() adapter.DNSQueryOptions {
	return adapter.DNSQueryOptions{}
}

type recordedDatagram struct {
	payload []byte
	addr    net.Addr
}

type recordedPacket struct {
	payload     []byte
	destination M.Socksaddr
}

type recordingPacketConn struct {
	writeToCalls     []recordedDatagram
	writePacketCalls []recordedPacket
}

func (c *recordingPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	return 0, nil, net.ErrClosed
}

func (c *recordingPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	c.writeToCalls = append(c.writeToCalls, recordedDatagram{payload: append([]byte(nil), p...), addr: addr})
	return len(p), nil
}

func (c *recordingPacketConn) Close() error                       { return nil }
func (c *recordingPacketConn) LocalAddr() net.Addr                { return &net.UDPAddr{} }
func (c *recordingPacketConn) SetDeadline(t time.Time) error      { return nil }
func (c *recordingPacketConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *recordingPacketConn) SetWriteDeadline(t time.Time) error { return nil }

func (c *recordingPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, net.ErrClosed
}

func (c *recordingPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	c.writePacketCalls = append(c.writePacketCalls, recordedPacket{payload: append([]byte(nil), buffer.Bytes()...), destination: destination})
	buffer.Release()
	return nil
}

func (c *recordingPacketConn) CreatePacketBatchWriter() (N.PacketBatchWriter, bool) {
	return &recordingBatchWriter{conn: c}, true
}

type recordingBatchWriter struct {
	conn *recordingPacketConn
}

func (w *recordingBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	for index, buffer := range buffers {
		w.conn.writePacketCalls = append(w.conn.writePacketCalls, recordedPacket{payload: append([]byte(nil), buffer.Bytes()...), destination: destinations[index]})
		buffer.Release()
	}
	return nil
}

func newTestPacketBuffer(t *testing.T, payload string) *buf.Buffer {
	t.Helper()
	buffer := buf.NewSize(len(payload))
	n, err := buffer.Write([]byte(payload))
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	return buffer
}

func requirePacketBufferReleased(t *testing.T, buffer *buf.Buffer) {
	t.Helper()
	require.Zero(t, buffer.Len())
	require.Zero(t, buffer.Cap())
	require.Nil(t, buffer.Bytes())
}

func requirePacketConn(t *testing.T, conn net.PacketConn) N.NetPacketConn {
	t.Helper()
	packetConn, loaded := conn.(N.NetPacketConn)
	require.True(t, loaded)
	return packetConn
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
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{UDPDisableDomainUnmapping: true})
	domainDestination := M.ParseSocksaddr("example.com:53")

	gotConn, gotAddress, err := outbound.ListenPacketWithDestination(ctx, domainDestination)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	require.IsType(t, (*iponly.PacketConn)(nil), gotConn)
	require.Equal(t, destinationAddress, gotAddress)
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	droppedDomain := newTestPacketBuffer(t, "domain-destination")
	require.NoError(t, packetConn.WritePacket(droppedDomain, domainDestination))
	require.Empty(t, recorder.writePacketCalls)
	require.Empty(t, recorder.writeToCalls)
	requirePacketBufferReleased(t, droppedDomain)

	droppedOtherDomain := newTestPacketBuffer(t, "other-domain-destination")
	require.NoError(t, packetConn.WritePacket(droppedOtherDomain, M.ParseSocksaddr("second-domain.example:53")))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, droppedOtherDomain)

	n, err := gotConn.WriteTo([]byte("domain-address"), domainDestination)
	require.NoError(t, err)
	require.Equal(t, len("domain-address"), n)
	require.Empty(t, recorder.writeToCalls)

	ipDestination := M.SocksaddrFrom(destinationAddress, 53)
	allowed := newTestPacketBuffer(t, "ip-destination")
	require.NoError(t, packetConn.WritePacket(allowed, ipDestination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("ip-destination"), recorder.writePacketCalls[0].payload)
	require.Equal(t, ipDestination, recorder.writePacketCalls[0].destination)
	requirePacketBufferReleased(t, allowed)

	n, err = gotConn.WriteTo([]byte("ip-address"), ipDestination)
	require.NoError(t, err)
	require.Equal(t, len("ip-address"), n)
	require.Len(t, recorder.writeToCalls, 1)
	require.Equal(t, []byte("ip-address"), recorder.writeToCalls[0].payload)
	require.Equal(t, ipDestination, recorder.writeToCalls[0].addr)
}

func TestDirectListenPacketWithDestinationUnmappingDisabled(t *testing.T) {
	t.Parallel()
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	destination := M.ParseSocksaddr("example.com:53")

	gotConn, gotAddress, err := outbound.ListenPacketWithDestination(context.Background(), destination)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	_, isNAT := gotConn.(bufio.NATPacketConn)
	require.True(t, isNAT)
	require.False(t, gotAddress.IsValid())
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	unmappedPayload := newTestPacketBuffer(t, "unmapped-domain")
	require.NoError(t, packetConn.WritePacket(unmappedPayload, destination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("unmapped-domain"), recorder.writePacketCalls[0].payload)
	require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), recorder.writePacketCalls[0].destination)
	requirePacketBufferReleased(t, unmappedPayload)

	otherDomainPayload := newTestPacketBuffer(t, "other-domain")
	require.NoError(t, packetConn.WritePacket(otherDomainPayload, M.ParseSocksaddr("second-domain.example:53")))
	require.Len(t, recorder.writePacketCalls, 1)
	requirePacketBufferReleased(t, otherDomainPayload)

	n, err := gotConn.WriteTo([]byte("unmapped-address"), destination)
	require.NoError(t, err)
	require.Equal(t, len("unmapped-address"), n)
	require.Len(t, recorder.writeToCalls, 1)
	require.Equal(t, []byte("unmapped-address"), recorder.writeToCalls[0].payload)
	require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), M.SocksaddrFromNet(recorder.writeToCalls[0].addr))

	n, err = gotConn.WriteTo([]byte("other-address"), M.ParseSocksaddr("second-domain.example:53"))
	require.NoError(t, err)
	require.Equal(t, len("other-address"), n)
	require.Len(t, recorder.writeToCalls, 1)
}

func TestDirectListenPacketWithDestinationUnresolvedDestination(t *testing.T) {
	t.Parallel()
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder}
	outbound := newTestPacketOutbound(t, stub)
	destination := M.ParseSocksaddr("example.com:53")

	gotConn, gotAddress, err := outbound.ListenPacketWithDestination(context.Background(), destination)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	require.IsType(t, (*iponly.PacketConn)(nil), gotConn)
	_, isNAT := gotConn.(bufio.NATPacketConn)
	require.False(t, isNAT)
	require.False(t, gotAddress.IsValid())
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	dropped := newTestPacketBuffer(t, "unresolved-domain")
	require.NoError(t, packetConn.WritePacket(dropped, destination))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, dropped)

	n, err := gotConn.WriteTo([]byte("unresolved-address"), destination)
	require.NoError(t, err)
	require.Equal(t, len("unresolved-address"), n)
	require.Empty(t, recorder.writeToCalls)
}

func TestDirectListenPacketWithDestinationBatchDropsNonIPDestinations(t *testing.T) {
	t.Parallel()
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	destination := M.ParseSocksaddr("example.com:53")

	gotConn, gotAddress, err := outbound.ListenPacketWithDestination(context.Background(), destination)
	require.NoError(t, err)
	require.False(t, gotAddress.IsValid())
	packetConn := requirePacketConn(t, gotConn)
	batchCreator, loaded := packetConn.(N.PacketBatchWriteCreator)
	require.True(t, loaded)
	writer, created := batchCreator.CreatePacketBatchWriter()
	require.True(t, created)
	require.NotNil(t, writer)

	unmapped := newTestPacketBuffer(t, "batch-unmapped")
	otherDomain := newTestPacketBuffer(t, "batch-other-domain")
	ipDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.9"), 53)
	ipPayload := newTestPacketBuffer(t, "batch-ip")
	require.NoError(t, writer.WritePacketBatch(
		[]*buf.Buffer{unmapped, otherDomain, ipPayload},
		[]M.Socksaddr{destination, M.ParseSocksaddr("second-domain.example:53"), ipDestination},
	))
	require.Len(t, recorder.writePacketCalls, 2)
	require.Equal(t, []byte("batch-unmapped"), recorder.writePacketCalls[0].payload)
	require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), recorder.writePacketCalls[0].destination)
	require.Equal(t, []byte("batch-ip"), recorder.writePacketCalls[1].payload)
	require.Equal(t, ipDestination, recorder.writePacketCalls[1].destination)
	requirePacketBufferReleased(t, unmapped)
	requirePacketBufferReleased(t, otherDomain)
	requirePacketBufferReleased(t, ipPayload)
}

func TestDirectListenPacketWithDestinationRejectsLoopback(t *testing.T) {
	t.Parallel()
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: netip.MustParseAddr("10.0.0.1")}
	outbound := newTestPacketOutbound(t, stub)
	outbound.myAddresses.Store([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{UDPDisableDomainUnmapping: true})

	conn, gotAddress, err := outbound.ListenPacketWithDestination(ctx, M.SocksaddrFrom(netip.MustParseAddr("10.0.0.1"), 53))
	require.ErrorContains(t, err, "loopback connection to TUN range")
	require.Nil(t, conn)
	require.False(t, gotAddress.IsValid())
	require.False(t, stub.listenPacketCalled)
	require.False(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenSerialNetworkPacketCalled)
}

func TestDirectListenPacketUnmappingDisabled(t *testing.T) {
	t.Parallel()
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	destination := M.ParseSocksaddr("example.com:53")
	otherDestination := M.ParseSocksaddr("second-domain.example:53")

	gotConn, err := outbound.ListenPacket(context.Background(), destination)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	_, isNAT := gotConn.(bufio.NATPacketConn)
	require.True(t, isNAT)
	_, wrappedIPOnly := common.Cast[*iponly.PacketConn](gotConn)
	require.True(t, wrappedIPOnly)
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	firstPayload := newTestPacketBuffer(t, "first-domain")
	require.NoError(t, packetConn.WritePacket(firstPayload, destination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("first-domain"), recorder.writePacketCalls[0].payload)
	require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), recorder.writePacketCalls[0].destination)
	requirePacketBufferReleased(t, firstPayload)

	secondPayload := newTestPacketBuffer(t, "second-domain")
	require.NoError(t, packetConn.WritePacket(secondPayload, otherDestination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("first-domain"), recorder.writePacketCalls[0].payload)
	requirePacketBufferReleased(t, secondPayload)

	n, err := gotConn.WriteTo([]byte("first-address"), destination)
	require.NoError(t, err)
	require.Equal(t, len("first-address"), n)
	require.Len(t, recorder.writeToCalls, 1)
	require.Equal(t, []byte("first-address"), recorder.writeToCalls[0].payload)
	require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), M.SocksaddrFromNet(recorder.writeToCalls[0].addr))

	n, err = gotConn.WriteTo([]byte("second-address"), otherDestination)
	require.NoError(t, err)
	require.Equal(t, len("second-address"), n)
	require.Len(t, recorder.writeToCalls, 1)

	ipDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.9"), 53)
	ipPayload := newTestPacketBuffer(t, "ip-destination")
	require.NoError(t, packetConn.WritePacket(ipPayload, ipDestination))
	require.Len(t, recorder.writePacketCalls, 2)
	require.Equal(t, ipDestination, recorder.writePacketCalls[1].destination)
	requirePacketBufferReleased(t, ipPayload)
}

func TestDirectListenPacketUnmappingEnabled(t *testing.T) {
	t.Parallel()
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{UDPDisableDomainUnmapping: true})
	destination := M.ParseSocksaddr("example.com:53")

	gotConn, err := outbound.ListenPacket(ctx, destination)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	require.IsType(t, (*iponly.PacketConn)(nil), gotConn)
	_, isNAT := gotConn.(bufio.NATPacketConn)
	require.False(t, isNAT)
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	droppedDomain := newTestPacketBuffer(t, "domain-destination")
	require.NoError(t, packetConn.WritePacket(droppedDomain, destination))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, droppedDomain)

	droppedOtherDomain := newTestPacketBuffer(t, "other-domain-destination")
	require.NoError(t, packetConn.WritePacket(droppedOtherDomain, M.ParseSocksaddr("second-domain.example:53")))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, droppedOtherDomain)

	n, err := gotConn.WriteTo([]byte("domain-address"), destination)
	require.NoError(t, err)
	require.Equal(t, len("domain-address"), n)
	require.Empty(t, recorder.writeToCalls)

	ipDestination := M.SocksaddrFrom(destinationAddress, 53)
	allowed := newTestPacketBuffer(t, "ip-destination")
	require.NoError(t, packetConn.WritePacket(allowed, ipDestination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("ip-destination"), recorder.writePacketCalls[0].payload)
	require.Equal(t, ipDestination, recorder.writePacketCalls[0].destination)
	requirePacketBufferReleased(t, allowed)

	n, err = gotConn.WriteTo([]byte("ip-address"), ipDestination)
	require.NoError(t, err)
	require.Equal(t, len("ip-address"), n)
	require.Len(t, recorder.writeToCalls, 1)
	require.Equal(t, []byte("ip-address"), recorder.writeToCalls[0].payload)
	require.Equal(t, ipDestination, M.SocksaddrFromNet(recorder.writeToCalls[0].addr))
}

func TestDirectListenPacketUnresolvedDestination(t *testing.T) {
	t.Parallel()
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder}
	outbound := newTestPacketOutbound(t, stub)
	destination := M.ParseSocksaddr("example.com:53")

	gotConn, err := outbound.ListenPacket(context.Background(), destination)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	require.IsType(t, (*iponly.PacketConn)(nil), gotConn)
	_, isNAT := gotConn.(bufio.NATPacketConn)
	require.False(t, isNAT)
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	droppedDomain := newTestPacketBuffer(t, "unresolved-domain")
	require.NoError(t, packetConn.WritePacket(droppedDomain, destination))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, droppedDomain)

	droppedOtherDomain := newTestPacketBuffer(t, "second-domain")
	require.NoError(t, packetConn.WritePacket(droppedOtherDomain, M.ParseSocksaddr("second-domain.example:53")))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, droppedOtherDomain)

	n, err := gotConn.WriteTo([]byte("unresolved-address"), destination)
	require.NoError(t, err)
	require.Equal(t, len("unresolved-address"), n)
	require.Empty(t, recorder.writeToCalls)

	ipDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 53)
	allowed := newTestPacketBuffer(t, "ip-destination")
	require.NoError(t, packetConn.WritePacket(allowed, ipDestination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("ip-destination"), recorder.writePacketCalls[0].payload)
	require.Equal(t, ipDestination, recorder.writePacketCalls[0].destination)
	requirePacketBufferReleased(t, allowed)

	n, err = gotConn.WriteTo([]byte("ip-address"), ipDestination)
	require.NoError(t, err)
	require.Equal(t, len("ip-address"), n)
	require.Len(t, recorder.writeToCalls, 1)
	require.Equal(t, []byte("ip-address"), recorder.writeToCalls[0].payload)
	require.Equal(t, ipDestination, M.SocksaddrFromNet(recorder.writeToCalls[0].addr))
}

func TestDirectListenPacketRejectsLoopback(t *testing.T) {
	t.Parallel()
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: netip.MustParseAddr("10.0.0.1")}
	outbound := newTestPacketOutbound(t, stub)
	outbound.myAddresses.Store([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})

	conn, err := outbound.ListenPacket(context.Background(), M.SocksaddrFrom(netip.MustParseAddr("10.0.0.1"), 53))
	require.ErrorContains(t, err, "loopback connection to TUN range")
	require.Nil(t, conn)
	require.False(t, stub.listenPacketCalled)
	require.False(t, stub.listenPacketWithDestinationUsed)
}

func TestDirectListenPacketPropagatesListenError(t *testing.T) {
	t.Parallel()
	recorder := &recordingPacketConn{}
	listenErr := errors.New("listen failed")
	stub := &stubPacketResolveDialer{conn: recorder, destination: netip.MustParseAddr("127.0.0.1"), listenErr: listenErr}
	outbound := newTestPacketOutbound(t, stub)

	conn, err := outbound.ListenPacket(context.Background(), M.ParseSocksaddr("example.com:53"))
	require.ErrorIs(t, err, listenErr)
	require.Nil(t, conn)
	require.True(t, stub.listenPacketWithDestinationUsed)
	require.False(t, stub.listenPacketCalled)
}

func TestDirectListenSerialNetworkPacketWrapsIPOnly(t *testing.T) {
	t.Parallel()
	destinationAddress := netip.MustParseAddr("127.0.0.1")
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
	outbound := newTestPacketOutbound(t, stub)
	domainDestination := M.ParseSocksaddr("example.com:53")

	gotConn, gotAddress, err := outbound.ListenSerialNetworkPacket(
		context.Background(),
		domainDestination,
		[]netip.Addr{destinationAddress},
		nil,
		nil,
		nil,
		0,
	)
	require.NoError(t, err)
	require.NotSame(t, recorder, gotConn)
	require.IsType(t, (*iponly.PacketConn)(nil), gotConn)
	require.Equal(t, destinationAddress, gotAddress)
	require.True(t, stub.listenSerialNetworkPacketCalled)
	require.False(t, stub.listenPacketCalled)
	packetConn := requirePacketConn(t, gotConn)

	dropped := newTestPacketBuffer(t, "domain-destination")
	require.NoError(t, packetConn.WritePacket(dropped, domainDestination))
	require.Empty(t, recorder.writePacketCalls)
	requirePacketBufferReleased(t, dropped)

	ipDestination := M.SocksaddrFrom(destinationAddress, 53)
	allowed := newTestPacketBuffer(t, "ip-destination")
	require.NoError(t, packetConn.WritePacket(allowed, ipDestination))
	require.Len(t, recorder.writePacketCalls, 1)
	require.Equal(t, []byte("ip-destination"), recorder.writePacketCalls[0].payload)
	require.Equal(t, ipDestination, recorder.writePacketCalls[0].destination)
	requirePacketBufferReleased(t, allowed)
}

func TestDirectListenSerialNetworkPacketRejectsLoopback(t *testing.T) {
	t.Parallel()
	recorder := &recordingPacketConn{}
	stub := &stubPacketResolveDialer{conn: recorder, destination: netip.MustParseAddr("10.0.0.1")}
	outbound := newTestPacketOutbound(t, stub)
	outbound.myAddresses.Store([]netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")})

	conn, gotAddress, err := outbound.ListenSerialNetworkPacket(
		context.Background(),
		M.ParseSocksaddr("example.com:53"),
		[]netip.Addr{netip.MustParseAddr("10.0.0.1")},
		nil,
		nil,
		nil,
		0,
	)
	require.ErrorContains(t, err, "loopback connection to TUN range")
	require.Nil(t, conn)
	require.False(t, gotAddress.IsValid())
	require.False(t, stub.listenSerialNetworkPacketCalled)
	require.False(t, stub.listenPacketCalled)
}
