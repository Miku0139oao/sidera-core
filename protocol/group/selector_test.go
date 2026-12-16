package group

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type stubGroupOutbound struct {
	outbound.Adapter
	conn       net.Conn
	packetConn net.PacketConn
}

func newStubGroupOutbound(tag string, conn net.Conn, packetConn net.PacketConn) *stubGroupOutbound {
	return &stubGroupOutbound{
		Adapter:    outbound.NewAdapter("stub", tag, []string{N.NetworkTCP, N.NetworkUDP}, nil),
		conn:       conn,
		packetConn: packetConn,
	}
}

func (s *stubGroupOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return s.conn, nil
}

func (s *stubGroupOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return s.packetConn, nil
}

type recordingGroupConn struct {
	net.Conn
	closeCount atomic.Int32
}

func (c *recordingGroupConn) Close() error {
	c.closeCount.Add(1)
	return nil
}

type recordingGroupPacketConn struct {
	N.NetPacketConn
	closeCount atomic.Int32
}

func (c *recordingGroupPacketConn) Close() error {
	c.closeCount.Add(1)
	return nil
}

type recordingConnectionManager struct {
	connectionThis       N.Dialer
	packetConnectionThis N.Dialer
	packetConn           net.PacketConn
	dialErr              error
}

func (m *recordingConnectionManager) Start(adapter.StartStage) error { return nil }
func (m *recordingConnectionManager) Close() error                   { return nil }
func (m *recordingConnectionManager) Count() int                     { return 0 }
func (m *recordingConnectionManager) CloseAll()                      {}
func (m *recordingConnectionManager) TrackConn(conn net.Conn) net.Conn {
	return conn
}

func (m *recordingConnectionManager) TrackPacketConn(conn net.PacketConn) net.PacketConn {
	return conn
}

func (m *recordingConnectionManager) NewConnection(ctx context.Context, this N.Dialer, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	m.connectionThis = this
	_, err := this.DialContext(ctx, N.NetworkTCP, metadata.Destination)
	m.dialErr = errors.Join(m.dialErr, err)
}

func (m *recordingConnectionManager) NewPacketConnection(ctx context.Context, this N.Dialer, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	m.packetConnectionThis = this
	packetConn, err := this.ListenPacket(ctx, metadata.Destination)
	m.packetConn = packetConn
	m.dialErr = errors.Join(m.dialErr, err)
}

func TestSelectorInterruptsRoutedConnections(t *testing.T) {
	manager := &recordingConnectionManager{}
	ctx := service.ContextWith[adapter.ConnectionManager](context.Background(), manager)
	firstConn := &recordingGroupConn{}
	secondConn := &recordingGroupConn{}
	firstPacketConn := &recordingGroupPacketConn{}
	secondPacketConn := &recordingGroupPacketConn{}
	selector, err := NewSelector(ctx, nil, logger.NOP(), "select", option.SelectorOutboundOptions{
		Outbounds:                 []string{"a", "b"},
		InterruptExistConnections: true,
	})
	require.NoError(t, err)
	s := selector.(*Selector)
	firstOutbound := newStubGroupOutbound("a", firstConn, firstPacketConn)
	secondOutbound := newStubGroupOutbound("b", secondConn, secondPacketConn)
	s.outbounds["a"] = firstOutbound
	s.outbounds["b"] = secondOutbound
	s.selected.Store(firstOutbound)
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}

	s.NewConnection(ctx, &recordingGroupConn{}, metadata, nil)
	require.Same(t, s, manager.connectionThis)
	require.NoError(t, manager.dialErr)
	require.Equal(t, int32(0), firstConn.closeCount.Load())
	require.True(t, s.SelectOutbound("b"))
	require.Equal(t, int32(1), firstConn.closeCount.Load())
	require.Equal(t, int32(0), secondConn.closeCount.Load())

	s.NewPacketConnection(ctx, &recordingGroupPacketConn{}, metadata, nil)
	require.Same(t, s, manager.packetConnectionThis)
	require.NoError(t, manager.dialErr)
	require.NotNil(t, manager.packetConn)
	require.NotSame(t, secondPacketConn, manager.packetConn, "successful packet connection must be wrapped by the selector interrupt group")
	require.Equal(t, int32(0), secondPacketConn.closeCount.Load())
	require.True(t, s.SelectOutbound("a"))
	require.Equal(t, int32(1), secondPacketConn.closeCount.Load())
	require.Equal(t, int32(0), firstPacketConn.closeCount.Load())
}
