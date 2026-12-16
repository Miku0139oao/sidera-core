package shadowsocks

import (
	"bytes"
	"context"
	"encoding/base64"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing-shadowsocks"
	"github.com/sagernet/sing-shadowsocks/shadowaead_2022"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

const testShadowsocksMethod = "2022-blake3-aes-128-gcm"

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

func requireDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("connection handler did not return")
	}
}

func TestInboundNewConnectionPropagatesDetourUser(t *testing.T) {
	router := newUserCaptureRouter()
	inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.ShadowsocksInboundOptions{
		Method:        shadowsocks.MethodNone,
		ListenOptions: option.ListenOptions{Detour: "detour-tag"},
	})
	require.NoError(t, err)
	inbound, ok := inboundInterface.(adapter.TCPInjectableInbound)
	require.True(t, ok)

	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		inbound.NewConnection(context.Background(), serverConn, adapter.InboundContext{User: "outer"}, nil)
	}()
	err = M.SocksaddrSerializer.WriteAddrPort(clientConn, M.ParseSocksaddr("example.com:443"))
	require.NoError(t, err)
	metadata := requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "outer", metadata.User)
	require.Equal(t, "test", metadata.Inbound)
	require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck
	require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
	requireDone(t, done)
}

func TestMultiInboundNewConnectionPropagatesUser(t *testing.T) {
	iPSK := bytes.Repeat([]byte{0x11}, 16)
	uPSK := bytes.Repeat([]byte{0x22}, 16)
	for _, testCase := range []struct {
		name         string
		userName     string
		expectedUser string
	}{
		{name: "namedUserOverridesDetourUser", userName: "alice", expectedUser: "alice"},
		{name: "unnamedUserKeepsDetourUser", userName: "", expectedUser: "outer"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router := newUserCaptureRouter()
			inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.ShadowsocksInboundOptions{
				Method:   testShadowsocksMethod,
				Password: base64.StdEncoding.EncodeToString(iPSK),
				Users: []option.ShadowsocksUser{{
					Name:     testCase.userName,
					Password: base64.StdEncoding.EncodeToString(uPSK),
				}},
				ListenOptions: option.ListenOptions{Detour: "detour-tag"},
			})
			require.NoError(t, err)
			inbound, ok := inboundInterface.(*MultiInbound)
			require.True(t, ok)
			client, err := shadowaead_2022.New(testShadowsocksMethod, [][]byte{iPSK, uPSK}, nil)
			require.NoError(t, err)

			serverConn, clientConn := net.Pipe()
			t.Cleanup(func() {
				clientConn.Close()
				serverConn.Close()
			})
			done := make(chan struct{})
			go func() {
				defer close(done)
				inbound.NewConnection(context.Background(), serverConn, adapter.InboundContext{User: "outer"}, nil)
			}()
			_, err = client.DialConn(clientConn, M.ParseSocksaddr("example.com:443"))
			require.NoError(t, err)
			metadata := requireConnectionMetadata(t, router.connectionMetadata)
			require.Equal(t, testCase.expectedUser, metadata.User)
			require.Equal(t, "test", metadata.Inbound)
			require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck
			require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
			requireDone(t, done)
		})
	}
}

func TestRelayInboundNewConnectionPropagatesUser(t *testing.T) {
	iPSK := bytes.Repeat([]byte{0x33}, 16)
	uPSK := bytes.Repeat([]byte{0x44}, 16)
	for _, testCase := range []struct {
		name            string
		destinationName string
		expectedUser    string
	}{
		{name: "namedDestinationOverridesDetourUser", destinationName: "alice", expectedUser: "alice"},
		{name: "unnamedDestinationKeepsDetourUser", destinationName: "", expectedUser: "outer"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			router := newUserCaptureRouter()
			inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.ShadowsocksInboundOptions{
				Method:   testShadowsocksMethod,
				Password: base64.StdEncoding.EncodeToString(iPSK),
				Destinations: []option.ShadowsocksDestination{{
					Name:     testCase.destinationName,
					Password: base64.StdEncoding.EncodeToString(uPSK),
					ServerOptions: option.ServerOptions{
						Server:     "127.0.0.1",
						ServerPort: 443,
					},
				}},
				ListenOptions: option.ListenOptions{Detour: "detour-tag"},
			})
			require.NoError(t, err)
			inbound, ok := inboundInterface.(*RelayInbound)
			require.True(t, ok)
			client, err := shadowaead_2022.New(testShadowsocksMethod, [][]byte{iPSK, uPSK}, nil)
			require.NoError(t, err)

			serverConn, clientConn := net.Pipe()
			t.Cleanup(func() {
				clientConn.Close()
				serverConn.Close()
			})
			done := make(chan struct{})
			go func() {
				defer close(done)
				inbound.NewConnection(context.Background(), serverConn, adapter.InboundContext{User: "outer"}, nil)
			}()
			_, err = client.DialConn(clientConn, M.ParseSocksaddr("example.com:443"))
			require.NoError(t, err)
			metadata := requireConnectionMetadata(t, router.connectionMetadata)
			require.Equal(t, testCase.expectedUser, metadata.User)
			require.Equal(t, "test", metadata.Inbound)
			require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck
			require.Equal(t, M.ParseSocksaddrHostPort("127.0.0.1", 443), metadata.Destination)
			requireDone(t, done)
		})
	}
}

func TestNewPacketConnectionPreservesDetour(t *testing.T) {
	router := newUserCaptureRouter()
	inbound := &Inbound{
		router: router,
		logger: logger.NOP(),
		listener: listener.New(listener.Options{
			Listen: option.ListenOptions{Detour: "detour-tag"},
		}),
	}
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{User: "outer"})
	err := inbound.newPacketConnection(ctx, nil, adapter.InboundContext{})
	require.NoError(t, err)
	metadata := requireConnectionMetadata(t, router.packetMetadata)
	require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck
}
