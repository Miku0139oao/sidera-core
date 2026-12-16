package shadowsocks

import (
	"context"
	"net"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type userCaptureRouter struct {
	adapter.ConnectionRouterEx
	metadata adapter.InboundContext
}

func (r *userCaptureRouter) RouteConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext) error {
	r.metadata = metadata
	return nil
}

func (r *userCaptureRouter) RoutePacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext) error {
	r.metadata = metadata
	return nil
}

func TestNewConnectionPreservesDetourUser(t *testing.T) {
	router := &userCaptureRouter{}
	inbound := &Inbound{
		router: router,
		logger: logger.NOP(),
		listener: listener.New(listener.Options{
			Listen: option.ListenOptions{Detour: "detour-tag"},
		}),
	}
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{User: "outer"})
	err := inbound.newConnection(ctx, nil, adapter.InboundContext{})
	require.NoError(t, err)
	require.Equal(t, "outer", router.metadata.User)
	require.Equal(t, "detour-tag", router.metadata.InboundDetour)
	err = inbound.newPacketConnection(ctx, nil, adapter.InboundContext{})
	require.NoError(t, err)
	require.Equal(t, "detour-tag", router.metadata.InboundDetour)
}
