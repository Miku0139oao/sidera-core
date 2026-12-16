package socks

import (
	"context"
	"net"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/auth"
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

func (r *userCaptureRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.metadata = metadata
}

func (r *userCaptureRouter) RoutePacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.metadata = metadata
}

func TestNoAuthInboundIgnoresDetourUser(t *testing.T) {
	router := &userCaptureRouter{}
	inbound := &Inbound{
		router: router,
		logger: logger.NOP(),
	}
	inbound.userState.Store(&userState{})
	ctx := auth.ContextWithUser(context.Background(), "raw-credential")
	inbound.newUserConnection(ctx, nil, adapter.InboundContext{}, nil)
	require.Empty(t, router.metadata.User)
}

func TestAuthenticatedInboundUsesContextUser(t *testing.T) {
	router := &userCaptureRouter{}
	inbound := &Inbound{
		router: router,
		logger: logger.NOP(),
	}
	inbound.userState.Store(&userState{authenticator: auth.NewAuthenticator([]auth.User{{Username: "alice", Password: "secret"}})})
	ctx := auth.ContextWithUser(context.Background(), "alice")
	inbound.newUserConnection(ctx, nil, adapter.InboundContext{}, nil)
	require.Equal(t, "alice", router.metadata.User)
}
