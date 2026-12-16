package group

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type packetHandlerOutbound struct {
	*stubGroupOutbound
	called bool
	conn   N.PacketConn
}

func (o *packetHandlerOutbound) NewPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	o.called = true
	o.conn = conn
}

func newPacketTestURLTest(connection adapter.ConnectionManager, outbound adapter.Outbound) *URLTest {
	return &URLTest{
		logger:     logger.NOP(),
		connection: connection,
		group: &URLTestGroup{
			logger:              logger.NOP(),
			history:             urltest.NewHistoryStorage(),
			interruptGroup:      interrupt.NewGroup(),
			outbounds:           []adapter.Outbound{outbound},
			selectedOutboundUDP: outbound,
		},
	}
}

func TestURLTestNewPacketConnectionForwardsHandler(t *testing.T) {
	manager := &recordingConnectionManager{}
	handler := &packetHandlerOutbound{stubGroupOutbound: newStubGroupOutbound("handler", nil, &recordingGroupPacketConn{})}
	urlTest := newPacketTestURLTest(manager, handler)
	conn := &recordingGroupPacketConn{}
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}
	urlTest.NewPacketConnection(context.Background(), conn, metadata, nil)
	require.True(t, handler.called)
	require.Same(t, conn, handler.conn)
	require.Nil(t, manager.packetConnectionThis)
}

func TestURLTestNewPacketConnectionFallsBackToConnectionManager(t *testing.T) {
	manager := &recordingConnectionManager{}
	packetConn := &recordingGroupPacketConn{}
	outbound := newStubGroupOutbound("plain", nil, packetConn)
	urlTest := newPacketTestURLTest(manager, outbound)
	conn := &recordingGroupPacketConn{}
	metadata := adapter.InboundContext{Destination: M.Socksaddr{Fqdn: "example.com", Port: 443}}
	urlTest.NewPacketConnection(context.Background(), conn, metadata, nil)
	require.Same(t, urlTest, manager.packetConnectionThis)
	require.NoError(t, manager.dialErr)
	require.NotNil(t, manager.packetConn)
}
