package group

import (
	"context"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

func newPacketTestURLTest(connection adapter.ConnectionManager, outbounds ...adapter.Outbound) *URLTest {
	return &URLTest{
		logger:     logger.NOP(),
		connection: connection,
		group: &URLTestGroup{
			logger:              logger.NOP(),
			history:             urltest.NewHistoryStorage(),
			interruptGroup:      interrupt.NewGroup(),
			outbounds:           outbounds,
			selectedOutboundUDP: outbounds[0],
		},
	}
}

func TestURLTestNewPacketConnectionWrapsInterruptGroup(t *testing.T) {
	manager := &recordingConnectionManager{}
	packetConn := &recordingGroupPacketConn{}
	handler := newRecordingHandlerOutbound("handler", nil, packetConn, manager)
	urlTest := newPacketTestURLTest(manager, handler)
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}
	inboundConn := &recordingGroupPacketConn{}
	urlTest.NewPacketConnection(context.Background(), inboundConn, metadata, nil)
	require.Zero(t, handler.packetConnectionCalled.Load(), "URLTest must not forward packet connections directly to a handler member")
	require.Same(t, urlTest, manager.packetConnectionThis)
	require.Same(t, inboundConn, manager.packetConnInbound)
	require.NoError(t, manager.dialErr)
	require.NotNil(t, manager.packetConn)
	require.NotSame(t, packetConn, manager.packetConn, "successful packet connection must be wrapped by the URLTest interrupt group")
	require.Zero(t, packetConn.closeCount.Load())
	urlTest.group.interruptGroup.Interrupt(true)
	require.Equal(t, int32(1), packetConn.closeCount.Load())
}

func TestURLTestNewPacketConnectionRejectedDialKeepsMember(t *testing.T) {
	rejectedErr := E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443")
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}

	t.Run("direct_member", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		history := urltest.NewHistoryStorage()
		rejected := newDialErrorOutbound("a", rejectedErr)
		healthy := newStubGroupOutbound("b", nil, &recordingGroupPacketConn{})
		urlTest := newPacketTestURLTest(manager, rejected, healthy)
		urlTest.group.history = history
		history.StoreURLTestHistory("a", &adapter.URLTestHistory{Time: time.Now(), Delay: 100})
		history.StoreURLTestHistory("b", &adapter.URLTestHistory{Time: time.Now(), Delay: 20})

		urlTest.NewPacketConnection(context.Background(), &recordingGroupPacketConn{}, metadata, nil)

		require.Same(t, urlTest, manager.packetConnectionThis)
		require.ErrorIs(t, manager.dialErr, adapter.ErrPacketConnectionRejected)
		require.Nil(t, manager.packetConn)
		require.NotNil(t, history.LoadURLTestHistory("a"), "a rejected destination says nothing about the member")
		require.NotNil(t, history.LoadURLTestHistory("b"))
		require.Same(t, urlTest.group.outbounds[0], urlTest.group.selected(N.NetworkUDP))
	})
	t.Run("nested_selector_member", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		history := urltest.NewHistoryStorage()
		rejected := newDialErrorOutbound("real", rejectedErr)
		selector := &Selector{
			Adapter:    outbound.NewAdapter("selector", "sel", []string{N.NetworkTCP, N.NetworkUDP}, nil),
			connection: manager,
			outbounds:  map[string]adapter.Outbound{"real": rejected},
		}
		selector.selected.Store(rejected)
		healthy := newStubGroupOutbound("other", nil, &recordingGroupPacketConn{})
		urlTest := newPacketTestURLTest(manager, selector, healthy)
		urlTest.group.history = history
		history.StoreURLTestHistory("real", &adapter.URLTestHistory{Time: time.Now(), Delay: 100})
		history.StoreURLTestHistory("other", &adapter.URLTestHistory{Time: time.Now(), Delay: 20})

		urlTest.NewPacketConnection(context.Background(), &recordingGroupPacketConn{}, metadata, nil)

		require.Same(t, urlTest, manager.packetConnectionThis)
		require.ErrorIs(t, manager.dialErr, adapter.ErrPacketConnectionRejected)
		require.Nil(t, manager.packetConn)
		require.NotNil(t, history.LoadURLTestHistory("real"), "a rejected destination says nothing about the member")
		require.NotNil(t, history.LoadURLTestHistory("other"))
		require.Same(t, urlTest.group.outbounds[0], urlTest.group.selected(N.NetworkUDP))
	})
	t.Run("handler_member", func(t *testing.T) {
		manager := &recordingConnectionManager{}
		history := urltest.NewHistoryStorage()
		failing := newRecordingHandlerOutbound("failing", nil, nil, manager)
		failing.listenErr = rejectedErr
		healthy := newStubGroupOutbound("healthy", nil, &recordingGroupPacketConn{})
		urlTest := newPacketTestURLTest(manager, failing, healthy)
		urlTest.group.history = history
		history.StoreURLTestHistory("failing", &adapter.URLTestHistory{Time: time.Now(), Delay: 100})
		history.StoreURLTestHistory("healthy", &adapter.URLTestHistory{Time: time.Now(), Delay: 20})

		urlTest.NewPacketConnection(context.Background(), &recordingGroupPacketConn{}, metadata, nil)

		require.Zero(t, failing.packetConnectionCalled.Load(), "URLTest must not forward packet connections directly to a handler member")
		require.Same(t, urlTest, manager.packetConnectionThis)
		require.ErrorIs(t, manager.dialErr, adapter.ErrPacketConnectionRejected)
		require.Nil(t, manager.packetConn)
		require.NotNil(t, history.LoadURLTestHistory("failing"), "a rejected destination says nothing about the member")
		require.NotNil(t, history.LoadURLTestHistory("healthy"))
		require.Same(t, urlTest.group.outbounds[0], urlTest.group.selected(N.NetworkUDP))
	})
}
