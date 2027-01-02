package anytls

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	singAnyTLS "github.com/anytls/sing-anytls"
	"github.com/stretchr/testify/require"
)

type userCaptureRouter struct {
	adapter.Router
	connectionMetadata chan adapter.InboundContext
	packetMetadata     chan adapter.InboundContext
}

func newUserCaptureRouter() *userCaptureRouter {
	return &userCaptureRouter{
		connectionMetadata: make(chan adapter.InboundContext, 4),
		packetMetadata:     make(chan adapter.InboundContext, 4),
	}
}

func (r *userCaptureRouter) RouteConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext) error {
	r.connectionMetadata <- metadata
	return nil
}

func (r *userCaptureRouter) RoutePacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext) error {
	r.packetMetadata <- metadata
	return nil
}

func (r *userCaptureRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.connectionMetadata <- metadata
}

func (r *userCaptureRouter) RoutePacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.packetMetadata <- metadata
}

func requireConnectionMetadata(t *testing.T, metadataChannel <-chan adapter.InboundContext) adapter.InboundContext {
	t.Helper()
	select {
	case metadata := <-metadataChannel:
		return metadata
	case <-time.After(5 * time.Second):
		t.Fatal("connection was not routed")
		return adapter.InboundContext{}
	}
}

func TestNewConnectionPropagatesAuthenticatedUser(t *testing.T) {
	router := newUserCaptureRouter()
	inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.AnyTLSInboundOptions{
		Users:         []option.AnyTLSUser{{Name: "alice", Password: "password"}},
		ListenOptions: option.ListenOptions{Detour: "detour-tag"},
	})
	require.NoError(t, err)
	inbound := inboundInterface.(*Inbound)

	var (
		access      sync.Mutex
		serverDones []chan struct{}
	)
	dialOut := func(dialCtx context.Context) (net.Conn, error) {
		serverConn, clientConn := net.Pipe()
		done := make(chan struct{})
		access.Lock()
		serverDones = append(serverDones, done)
		access.Unlock()
		go func() {
			defer close(done)
			defer serverConn.Close()
			inbound.NewConnection(dialCtx, serverConn, adapter.InboundContext{
				User:   "outer",
				Source: M.ParseSocksaddr("127.0.0.1:12345"),
			}, nil)
		}()
		return clientConn, nil
	}
	client, err := singAnyTLS.NewClient(context.Background(), singAnyTLS.ClientConfig{
		Password: "password",
		DialOut:  dialOut,
		Logger:   logger.NOP(),
	})
	require.NoError(t, err)
	defer func() {
		_ = client.Close()
		access.Lock()
		dones := append([]chan struct{}(nil), serverDones...)
		access.Unlock()
		for _, done := range dones {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("inbound connection did not return after close")
			}
		}
	}()

	proxyConn, err := client.CreateProxy(context.Background(), M.ParseSocksaddr("example.com:443"))
	require.NoError(t, err)
	defer proxyConn.Close()

	metadata := requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "alice", metadata.User)
	require.Equal(t, "test", metadata.Inbound)
	require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck
	require.Equal(t, M.ParseSocksaddr("127.0.0.1:12345"), metadata.Source)
	require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
}

func TestNewConnectionExPropagatesDetourUser(t *testing.T) {
	router := newUserCaptureRouter()
	inbound := &Inbound{
		router:   router,
		logger:   logger.NOP(),
		listener: listener.New(listener.Options{Listen: option.ListenOptions{Detour: "detour-tag"}}),
		users:    []adapter.ManagedUser{{Name: "alice"}},
	}
	source := M.ParseSocksaddr("127.0.0.1:12345")
	destination := M.ParseSocksaddr("example.com:443")

	detourCtx := adapter.WithContext(context.Background(), &adapter.InboundContext{User: "outer"})
	(*inboundHandler)(inbound).NewConnectionEx(detourCtx, nil, source, destination, nil)
	metadata := requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "outer", metadata.User)
	require.Equal(t, source, metadata.Source)
	require.Equal(t, destination, metadata.Destination)

	authenticatedCtx := auth.ContextWithUser(detourCtx, "alice")
	(*inboundHandler)(inbound).NewConnectionEx(authenticatedCtx, nil, source, destination, nil)
	metadata = requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "alice", metadata.User)
}
