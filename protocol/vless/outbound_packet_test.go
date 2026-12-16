package vless

import (
	"context"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type drainTestPacketConn struct {
	packets      [][]byte
	readCount    int
	readDeadline time.Time
	closed       bool
}

func newDrainTestPacketConn(packetCount int) *drainTestPacketConn {
	packets := make([][]byte, packetCount)
	for i := range packets {
		packets[i] = []byte{byte(i + 1)}
	}
	return &drainTestPacketConn{packets: packets}
}

func (c *drainTestPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	if c.readCount >= len(c.packets) {
		return M.Socksaddr{}, io.EOF
	}
	_, err := buffer.Write(c.packets[c.readCount])
	c.readCount++
	if err != nil {
		return M.Socksaddr{}, err
	}
	return M.Socksaddr{}, nil
}

func (c *drainTestPacketConn) WritePacket(*buf.Buffer, M.Socksaddr) error { return nil }

func (c *drainTestPacketConn) Close() error {
	c.closed = true
	return nil
}

func (c *drainTestPacketConn) LocalAddr() net.Addr { return nil }

func (c *drainTestPacketConn) SetDeadline(time.Time) error { return nil }

func (c *drainTestPacketConn) SetReadDeadline(deadline time.Time) error {
	c.readDeadline = deadline
	return nil
}

func (c *drainTestPacketConn) SetWriteDeadline(time.Time) error { return nil }

type packetConnectionRecorder struct {
	called bool
	this   N.Dialer
}

func (m *packetConnectionRecorder) Start(adapter.StartStage) error { return nil }
func (m *packetConnectionRecorder) Close() error                   { return nil }
func (m *packetConnectionRecorder) Count() int                     { return 0 }
func (m *packetConnectionRecorder) CloseAll()                      {}

func (m *packetConnectionRecorder) TrackConn(conn net.Conn) net.Conn { return conn }

func (m *packetConnectionRecorder) TrackPacketConn(conn net.PacketConn) net.PacketConn {
	return conn
}

func (m *packetConnectionRecorder) NewConnection(context.Context, N.Dialer, net.Conn, adapter.InboundContext, N.CloseHandlerFunc) {
}

func (m *packetConnectionRecorder) NewPacketConnection(ctx context.Context, this N.Dialer, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	m.called = true
	m.this = this
}

func TestVisionRejectUDP443DrainsBeforeRejecting(t *testing.T) {
	manager := &packetConnectionRecorder{}
	outbound := &Outbound{xrayVisionRejectUDP443: true, connection: manager}
	packetConn := newDrainTestPacketConn(3)
	var (
		onCloseCalled  bool
		onCloseErr     error
		drainedAtClose int
	)
	outbound.NewPacketConnection(t.Context(), packetConn, adapter.InboundContext{
		Destination: M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443},
	}, func(err error) {
		onCloseCalled = true
		onCloseErr = err
		drainedAtClose = packetConn.readCount
	})
	require.True(t, packetConn.closed)
	require.True(t, onCloseCalled)
	require.ErrorContains(t, onCloseErr, "rejects UDP/443")
	require.Equal(t, 3, packetConn.readCount)
	require.Equal(t, 3, drainedAtClose)
	require.False(t, manager.called)
}

func TestVisionRejectUDP443DelegatesOtherPorts(t *testing.T) {
	manager := &packetConnectionRecorder{}
	outbound := &Outbound{xrayVisionRejectUDP443: true, connection: manager}
	packetConn := newDrainTestPacketConn(0)
	outbound.NewPacketConnection(t.Context(), packetConn, adapter.InboundContext{
		Destination: M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 8443},
	}, nil)
	require.True(t, manager.called)
	require.Same(t, outbound, manager.this)
	require.Equal(t, 0, packetConn.readCount)
	require.False(t, packetConn.closed)

	manager.called = false
	manager.this = nil
	disabled := &Outbound{xrayVisionRejectUDP443: false, connection: manager}
	disabled.NewPacketConnection(t.Context(), newDrainTestPacketConn(0), adapter.InboundContext{
		Destination: M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443},
	}, nil)
	require.True(t, manager.called)
	require.Same(t, disabled, manager.this)
}

func TestDropPacketConnDrainsUntilReadError(t *testing.T) {
	packetConn := newDrainTestPacketConn(4)
	dropPacketConn(t.Context(), packetConn)
	require.Equal(t, 4, packetConn.readCount)
	require.False(t, packetConn.closed)
	require.False(t, packetConn.readDeadline.IsZero())
}
