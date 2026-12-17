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
	"github.com/sagernet/sing/common"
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
	dialErr    error
	listenErr  error
}

func newStubGroupOutbound(tag string, conn net.Conn, packetConn net.PacketConn) *stubGroupOutbound {
	return &stubGroupOutbound{
		Adapter:    outbound.NewAdapter("stub", tag, []string{N.NetworkTCP, N.NetworkUDP}, nil),
		conn:       conn,
		packetConn: packetConn,
	}
}

func (s *stubGroupOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return s.conn, s.dialErr
}

func (s *stubGroupOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return s.packetConn, s.listenErr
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
	connectionInbound    net.Conn
	connectionConn       net.Conn
	packetConnectionThis N.Dialer
	packetConnInbound    N.PacketConn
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
	m.connectionInbound = conn
	remoteConn, err := this.DialContext(ctx, N.NetworkTCP, metadata.Destination)
	m.connectionConn = remoteConn
	m.dialErr = errors.Join(m.dialErr, err)
}

func (m *recordingConnectionManager) NewPacketConnection(ctx context.Context, this N.Dialer, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	m.packetConnectionThis = this
	m.packetConnInbound = conn
	packetConn, err := this.ListenPacket(ctx, metadata.Destination)
	m.packetConn = packetConn
	m.dialErr = errors.Join(m.dialErr, err)
}

type recordingHandlerOutbound struct {
	*stubGroupOutbound
	connectionManager      adapter.ConnectionManager
	connectionCalled       atomic.Int32
	packetConnectionCalled atomic.Int32
}

var (
	_ adapter.ConnectionHandler       = (*recordingHandlerOutbound)(nil)
	_ adapter.PacketConnectionHandler = (*recordingHandlerOutbound)(nil)
)

func newRecordingHandlerOutbound(tag string, conn net.Conn, packetConn net.PacketConn, connectionManager adapter.ConnectionManager) *recordingHandlerOutbound {
	return &recordingHandlerOutbound{
		stubGroupOutbound: newStubGroupOutbound(tag, conn, packetConn),
		connectionManager: connectionManager,
	}
}

func (h *recordingHandlerOutbound) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	h.connectionCalled.Add(1)
	h.connectionManager.NewConnection(ctx, h, conn, metadata, onClose)
}

func (h *recordingHandlerOutbound) NewPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	h.packetConnectionCalled.Add(1)
	h.connectionManager.NewPacketConnection(ctx, h, conn, metadata, onClose)
}

func newInterruptTestSelector(t *testing.T, manager adapter.ConnectionManager, tags []string, interruptExternalConnections bool) *Selector {
	t.Helper()
	ctx := service.ContextWith[adapter.ConnectionManager](context.Background(), manager)
	selector, err := NewSelector(ctx, nil, logger.NOP(), "select", option.SelectorOutboundOptions{
		Outbounds:                 tags,
		InterruptExistConnections: interruptExternalConnections,
	})
	require.NoError(t, err)
	return selector.(*Selector)
}

func newNestedURLTest(manager adapter.ConnectionManager, tag string, leaf adapter.Outbound) *URLTest {
	urlTest := newPacketTestURLTest(manager, leaf)
	urlTest.Adapter = outbound.NewAdapter("urltest", tag, []string{N.NetworkTCP, N.NetworkUDP}, []string{leaf.Tag()})
	return urlTest
}

func TestSelectorInterruptsRoutedConnections(t *testing.T) {
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}

	t.Run("plain_member", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		s := newInterruptTestSelector(t, manager, []string{"a", "b"}, true)
		firstConn := &recordingGroupConn{}
		secondConn := &recordingGroupConn{}
		firstPacketConn := &recordingGroupPacketConn{}
		secondPacketConn := &recordingGroupPacketConn{}
		firstOutbound := newStubGroupOutbound("a", firstConn, firstPacketConn)
		secondOutbound := newStubGroupOutbound("b", secondConn, secondPacketConn)
		s.outbounds["a"] = firstOutbound
		s.outbounds["b"] = secondOutbound
		s.selected.Store(firstOutbound)

		s.NewConnection(context.Background(), &recordingGroupConn{}, metadata, nil)
		require.Same(t, s, manager.connectionThis)
		require.NoError(t, manager.dialErr)
		require.NotNil(t, manager.connectionConn)
		require.NotSame(t, firstConn, manager.connectionConn)
		require.Equal(t, int32(0), firstConn.closeCount.Load())
		require.True(t, s.SelectOutbound("b"))
		require.Equal(t, int32(1), firstConn.closeCount.Load())
		require.Equal(t, int32(0), secondConn.closeCount.Load())

		s.NewPacketConnection(context.Background(), &recordingGroupPacketConn{}, metadata, nil)
		require.Same(t, s, manager.packetConnectionThis)
		require.NoError(t, manager.dialErr)
		require.NotNil(t, manager.packetConn)
		require.NotSame(t, secondPacketConn, manager.packetConn, "successful packet connection must be wrapped by the selector interrupt group")
		require.Equal(t, int32(0), secondPacketConn.closeCount.Load())
		require.True(t, s.SelectOutbound("a"))
		require.Equal(t, int32(1), secondPacketConn.closeCount.Load())
		require.Equal(t, int32(0), firstPacketConn.closeCount.Load())
	})

	t.Run("handler_member", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		s := newInterruptTestSelector(t, manager, []string{"a", "b"}, true)
		inboundConn := &recordingGroupConn{}
		leafConn := &recordingGroupConn{}
		inboundPacketConn := &recordingGroupPacketConn{}
		leafPacketConn := &recordingGroupPacketConn{}
		handler := newRecordingHandlerOutbound("a", leafConn, leafPacketConn, manager)
		s.outbounds["a"] = handler
		s.outbounds["b"] = newStubGroupOutbound("b", &recordingGroupConn{}, &recordingGroupPacketConn{})
		s.selected.Store(handler)

		s.NewConnection(context.Background(), inboundConn, metadata, nil)
		require.Equal(t, int32(1), handler.connectionCalled.Load())
		require.Same(t, handler, manager.connectionThis)
		require.NotSame(t, inboundConn, manager.connectionInbound, "handler-forwarded connection must be wrapped by the selector interrupt group")
		require.Same(t, inboundConn, common.Top(manager.connectionInbound))
		require.NoError(t, manager.dialErr)
		require.Equal(t, int32(0), inboundConn.closeCount.Load())
		require.True(t, s.SelectOutbound("b"))
		require.Equal(t, int32(1), inboundConn.closeCount.Load())
		require.Equal(t, int32(0), leafConn.closeCount.Load())

		require.True(t, s.SelectOutbound("a"))
		s.NewPacketConnection(context.Background(), inboundPacketConn, metadata, nil)
		require.Equal(t, int32(1), handler.packetConnectionCalled.Load())
		require.Same(t, handler, manager.packetConnectionThis)
		require.NotSame(t, inboundPacketConn, manager.packetConnInbound, "handler-forwarded packet connection must be wrapped by the selector interrupt group")
		require.Same(t, inboundPacketConn, common.Top(manager.packetConnInbound))
		require.NoError(t, manager.dialErr)
		require.Same(t, leafPacketConn, manager.packetConn, "handler members dial their own outbound packet connections")
		require.Equal(t, int32(0), inboundPacketConn.closeCount.Load())
		require.Equal(t, int32(0), leafPacketConn.closeCount.Load())
		require.True(t, s.SelectOutbound("b"))
		require.Equal(t, int32(1), inboundPacketConn.closeCount.Load())
		require.Equal(t, int32(0), leafPacketConn.closeCount.Load())
	})
}

func TestSelectorHandlerForwardingKeepsExternalConnections(t *testing.T) {
	manager := &recordingConnectionManager{}
	s := newInterruptTestSelector(t, manager, []string{"a", "b"}, false)
	handler := newRecordingHandlerOutbound("a", &recordingGroupConn{}, &recordingGroupPacketConn{}, manager)
	s.outbounds["a"] = handler
	s.outbounds["b"] = newStubGroupOutbound("b", &recordingGroupConn{}, &recordingGroupPacketConn{})
	s.selected.Store(handler)
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}

	tcpInbound := &recordingGroupConn{}
	packetInbound := &recordingGroupPacketConn{}
	s.NewConnection(context.Background(), tcpInbound, metadata, nil)
	s.NewPacketConnection(context.Background(), packetInbound, metadata, nil)
	require.True(t, s.SelectOutbound("b"))
	require.Equal(t, int32(0), tcpInbound.closeCount.Load(), "flows routed through a handler member must stay external")
	require.Equal(t, int32(0), packetInbound.closeCount.Load(), "packet flows routed through a handler member must stay external")
}

func TestSelectorInterruptsFlowsThroughNestedGroupHandlers(t *testing.T) {
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}

	t.Run("nested_urltest_tcp", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		outer := newInterruptTestSelector(t, manager, []string{"nested", "other"}, true)
		leafConn := &recordingGroupConn{}
		leaf := newStubGroupOutbound("leaf", leafConn, &recordingGroupPacketConn{})
		nested := newNestedURLTest(manager, "nested", leaf)
		outer.outbounds["nested"] = nested
		outer.outbounds["other"] = newStubGroupOutbound("other", &recordingGroupConn{}, &recordingGroupPacketConn{})
		outer.selected.Store(nested)

		inboundConn := &recordingGroupConn{}
		outer.NewConnection(context.Background(), inboundConn, metadata, nil)
		require.Same(t, nested, manager.connectionThis)
		require.NotSame(t, leafConn, manager.connectionConn)
		require.Same(t, leafConn, common.Top(manager.connectionConn))
		require.Equal(t, int32(0), inboundConn.closeCount.Load())
		require.True(t, outer.SelectOutbound("other"))
		require.Equal(t, int32(1), inboundConn.closeCount.Load(), "outer selector switch must close the routed connection")
		require.Equal(t, int32(0), leafConn.closeCount.Load())
		nested.group.interruptGroup.Interrupt(true)
		require.Equal(t, int32(1), leafConn.closeCount.Load())
	})

	t.Run("nested_urltest_packet", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		outer := newInterruptTestSelector(t, manager, []string{"nested", "other"}, true)
		leafPacketConn := &recordingGroupPacketConn{}
		leaf := newStubGroupOutbound("leaf", &recordingGroupConn{}, leafPacketConn)
		nested := newNestedURLTest(manager, "nested", leaf)
		outer.outbounds["nested"] = nested
		outer.outbounds["other"] = newStubGroupOutbound("other", &recordingGroupConn{}, &recordingGroupPacketConn{})
		outer.selected.Store(nested)

		inboundPacketConn := &recordingGroupPacketConn{}
		outer.NewPacketConnection(context.Background(), inboundPacketConn, metadata, nil)
		require.Same(t, nested, manager.packetConnectionThis)
		require.NotSame(t, inboundPacketConn, manager.packetConnInbound)
		require.Same(t, inboundPacketConn, common.Top(manager.packetConnInbound))
		require.NotSame(t, leafPacketConn, manager.packetConn)
		require.Same(t, leafPacketConn, common.Top(manager.packetConn))
		require.Equal(t, int32(0), inboundPacketConn.closeCount.Load())
		require.True(t, outer.SelectOutbound("other"))
		require.Equal(t, int32(1), inboundPacketConn.closeCount.Load(), "outer selector switch must close the routed packet connection")
		require.Equal(t, int32(0), leafPacketConn.closeCount.Load())
		nested.group.interruptGroup.Interrupt(true)
		require.Equal(t, int32(1), leafPacketConn.closeCount.Load())
	})

	t.Run("nested_selector_tcp", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		leafConn := &recordingGroupConn{}
		leaf := newStubGroupOutbound("leaf", leafConn, &recordingGroupPacketConn{})
		inner := newInterruptTestSelector(t, manager, []string{"leaf", "alternate"}, true)
		inner.outbounds["leaf"] = leaf
		inner.outbounds["alternate"] = newStubGroupOutbound("alternate", &recordingGroupConn{}, &recordingGroupPacketConn{})
		inner.selected.Store(leaf)
		outer := newInterruptTestSelector(t, manager, []string{"inner", "other"}, true)
		outer.outbounds["inner"] = inner
		outer.outbounds["other"] = newStubGroupOutbound("other", &recordingGroupConn{}, &recordingGroupPacketConn{})
		outer.selected.Store(inner)

		inboundConn := &recordingGroupConn{}
		outer.NewConnection(context.Background(), inboundConn, metadata, nil)
		require.Same(t, inner, manager.connectionThis)
		require.NotSame(t, inboundConn, manager.connectionInbound)
		require.Same(t, inboundConn, common.Top(manager.connectionInbound))
		require.NotSame(t, leafConn, manager.connectionConn)
		require.Same(t, leafConn, common.Top(manager.connectionConn))
		require.Equal(t, int32(0), inboundConn.closeCount.Load())
		require.True(t, outer.SelectOutbound("other"))
		require.Equal(t, int32(1), inboundConn.closeCount.Load(), "outer selector switch must close the routed connection")
		require.Equal(t, int32(0), leafConn.closeCount.Load())
		require.True(t, inner.SelectOutbound("alternate"))
		require.Equal(t, int32(1), leafConn.closeCount.Load())
	})

	t.Run("nested_selector_packet", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		leafPacketConn := &recordingGroupPacketConn{}
		leaf := newStubGroupOutbound("leaf", &recordingGroupConn{}, leafPacketConn)
		inner := newInterruptTestSelector(t, manager, []string{"leaf", "alternate"}, true)
		inner.outbounds["leaf"] = leaf
		inner.outbounds["alternate"] = newStubGroupOutbound("alternate", &recordingGroupConn{}, &recordingGroupPacketConn{})
		inner.selected.Store(leaf)
		outer := newInterruptTestSelector(t, manager, []string{"inner", "other"}, true)
		outer.outbounds["inner"] = inner
		outer.outbounds["other"] = newStubGroupOutbound("other", &recordingGroupConn{}, &recordingGroupPacketConn{})
		outer.selected.Store(inner)

		inboundPacketConn := &recordingGroupPacketConn{}
		outer.NewPacketConnection(context.Background(), inboundPacketConn, metadata, nil)
		require.Same(t, inner, manager.packetConnectionThis)
		require.NotSame(t, inboundPacketConn, manager.packetConnInbound)
		require.Same(t, inboundPacketConn, common.Top(manager.packetConnInbound))
		require.NotSame(t, leafPacketConn, manager.packetConn)
		require.Same(t, leafPacketConn, common.Top(manager.packetConn))
		require.Equal(t, int32(0), inboundPacketConn.closeCount.Load())
		require.True(t, outer.SelectOutbound("other"))
		require.Equal(t, int32(1), inboundPacketConn.closeCount.Load(), "outer selector switch must close the routed packet connection")
		require.Equal(t, int32(0), leafPacketConn.closeCount.Load())
		require.True(t, inner.SelectOutbound("alternate"))
		require.Equal(t, int32(1), leafPacketConn.closeCount.Load())
	})
}
