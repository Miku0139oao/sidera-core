package iponly

import (
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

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
	connectedCalls   int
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

func (c *recordingPacketConn) CreateConnectedPacketBatchWriter() (N.ConnectedPacketBatchWriter, bool) {
	return c, true
}

func (c *recordingPacketConn) WriteConnectedPacketBatch(buffers []*buf.Buffer) error {
	for _, buffer := range buffers {
		c.connectedCalls++
		buffer.Release()
	}
	return nil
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

type unresolvedAddr struct {
	address string
}

func (a unresolvedAddr) Network() string { return "udp" }
func (a unresolvedAddr) String() string  { return a.address }

func newTestBuffer(t *testing.T, payload string) *buf.Buffer {
	t.Helper()
	buffer := buf.NewSize(len(payload))
	n, err := buffer.Write([]byte(payload))
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	return buffer
}

func requireBufferReleased(t *testing.T, buffer *buf.Buffer) {
	t.Helper()
	require.Zero(t, buffer.Len())
	require.Zero(t, buffer.Cap())
	require.Nil(t, buffer.Bytes())
}

func TestPacketConnWriteToDropsNonIPDestinations(t *testing.T) {
	t.Parallel()
	underlying := &recordingPacketConn{}
	conn := NewPacketConn(logger.NOP(), underlying)

	n, err := conn.WriteTo([]byte("unresolved-socksaddr"), M.ParseSocksaddr("example.com:53"))
	require.NoError(t, err)
	require.Equal(t, len("unresolved-socksaddr"), n)

	n, err = conn.WriteTo([]byte("unresolved-addr"), unresolvedAddr{address: "second-domain.example:53"})
	require.NoError(t, err)
	require.Equal(t, len("unresolved-addr"), n)

	n, err = conn.WriteTo([]byte("empty-udp"), &net.UDPAddr{Port: 53})
	require.NoError(t, err)
	require.Equal(t, len("empty-udp"), n)

	require.Empty(t, underlying.writeToCalls)

	ipDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 53)
	n, err = conn.WriteTo([]byte("ip-destination"), ipDestination)
	require.NoError(t, err)
	require.Equal(t, len("ip-destination"), n)
	require.Len(t, underlying.writeToCalls, 1)
	require.Equal(t, []byte("ip-destination"), underlying.writeToCalls[0].payload)
	require.Equal(t, ipDestination, underlying.writeToCalls[0].addr)
}

func TestPacketConnWritePacketDropsNonIPDestinations(t *testing.T) {
	t.Parallel()
	underlying := &recordingPacketConn{}
	conn := NewPacketConn(logger.NOP(), underlying)

	droppedDomain := newTestBuffer(t, "dropped-domain")
	require.NoError(t, conn.WritePacket(droppedDomain, M.ParseSocksaddr("example.com:53")))
	require.Empty(t, underlying.writePacketCalls)
	requireBufferReleased(t, droppedDomain)

	droppedEmpty := newTestBuffer(t, "dropped-empty")
	require.NoError(t, conn.WritePacket(droppedEmpty, M.Socksaddr{}))
	require.Empty(t, underlying.writePacketCalls)
	requireBufferReleased(t, droppedEmpty)

	ipDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 53)
	allowed := newTestBuffer(t, "allowed")
	require.NoError(t, conn.WritePacket(allowed, ipDestination))
	require.Len(t, underlying.writePacketCalls, 1)
	require.Equal(t, []byte("allowed"), underlying.writePacketCalls[0].payload)
	require.Equal(t, ipDestination, underlying.writePacketCalls[0].destination)
	requireBufferReleased(t, allowed)
}

func TestPacketConnWritePacketBatchDropsNonIPDestinations(t *testing.T) {
	t.Parallel()
	underlying := &recordingPacketConn{}
	conn := NewPacketConn(logger.NOP(), underlying)
	writer, created := conn.CreatePacketBatchWriter()
	require.True(t, created)
	require.NotNil(t, writer)

	domainOne := newTestBuffer(t, "domain-one")
	ipOne := newTestBuffer(t, "ip-one")
	domainTwo := newTestBuffer(t, "domain-two")
	ipTwo := newTestBuffer(t, "ip-two")
	buffers := []*buf.Buffer{domainOne, ipOne, domainTwo, ipTwo}
	destinations := []M.Socksaddr{
		M.ParseSocksaddr("example.com:53"),
		M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 53),
		M.ParseSocksaddr("second-domain.example:53"),
		M.SocksaddrFrom(netip.MustParseAddr("127.0.0.2"), 53),
	}
	require.NoError(t, writer.WritePacketBatch(buffers, destinations))
	require.Len(t, underlying.writePacketCalls, 2)
	require.Equal(t, []byte("ip-one"), underlying.writePacketCalls[0].payload)
	require.Equal(t, M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 53), underlying.writePacketCalls[0].destination)
	require.Equal(t, []byte("ip-two"), underlying.writePacketCalls[1].payload)
	require.Equal(t, M.SocksaddrFrom(netip.MustParseAddr("127.0.0.2"), 53), underlying.writePacketCalls[1].destination)
	requireBufferReleased(t, domainOne)
	requireBufferReleased(t, ipOne)
	requireBufferReleased(t, domainTwo)
	requireBufferReleased(t, ipTwo)

	onlyDropped := []*buf.Buffer{newTestBuffer(t, "only-domain")}
	require.NoError(t, writer.WritePacketBatch(onlyDropped, []M.Socksaddr{M.ParseSocksaddr("example.com:53")}))
	require.Len(t, underlying.writePacketCalls, 2)
	requireBufferReleased(t, onlyDropped[0])

	mismatched := []*buf.Buffer{newTestBuffer(t, "mismatched")}
	err := writer.WritePacketBatch(mismatched, nil)
	require.ErrorIs(t, err, os.ErrInvalid)
	require.Len(t, underlying.writePacketCalls, 2)
	requireBufferReleased(t, mismatched[0])
}

func TestPacketConnConnectedBatchWriterPassThrough(t *testing.T) {
	t.Parallel()
	underlying := &recordingPacketConn{}
	conn := NewPacketConn(logger.NOP(), underlying)
	writer, created := conn.CreateConnectedPacketBatchWriter()
	require.True(t, created)
	require.NotNil(t, writer)
	require.NoError(t, writer.WriteConnectedPacketBatch([]*buf.Buffer{newTestBuffer(t, "connected")}))
	require.Equal(t, 1, underlying.connectedCalls)
}

func TestPacketConnUpstream(t *testing.T) {
	t.Parallel()
	underlying := &recordingPacketConn{}
	conn := NewPacketConn(logger.NOP(), underlying)
	require.True(t, conn.ReaderReplaceable())
	require.Same(t, underlying, conn.Upstream())
}
