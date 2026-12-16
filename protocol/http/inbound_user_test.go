package http

import (
	"bufio"
	"context"
	"encoding/base64"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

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

// signalReadConn reports the first Read so tests can swap managed users after
// the inbound captured its per-connection authenticator snapshot.
type signalReadConn struct {
	net.Conn
	once   sync.Once
	signal chan struct{}
}

func newSignalReadConn(conn net.Conn) *signalReadConn {
	return &signalReadConn{Conn: conn, signal: make(chan struct{})}
}

func (c *signalReadConn) Read(p []byte) (int, error) {
	c.once.Do(func() { close(c.signal) })
	return c.Conn.Read(p)
}

func detourContext(metadataUser string, authUser string) context.Context {
	ctx := adapter.WithContext(context.Background(), &adapter.InboundContext{User: metadataUser})
	if authUser != "" {
		ctx = auth.ContextWithUser(ctx, authUser)
	}
	return ctx
}

func basicAuthCredentials(username string, password string) string {
	return base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
}

func requireHTTPResponseStatus(t *testing.T, reader *bufio.Reader, expectedStatus string) {
	t.Helper()
	statusLine, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, expectedStatus, statusLine)
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		if line == "\r\n" {
			return
		}
	}
}

func TestManagedUserHotUpdateKeepsConnectionSnapshot(t *testing.T) {
	t.Run("usersAddedDuringConnection", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		serverConn, clientConn := net.Pipe()
		signalConn := newSignalReadConn(serverConn)
		t.Cleanup(func() {
			clientConn.Close()
			serverConn.Close()
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			inbound.NewConnection(detourContext("outer", "raw-credential"), signalConn, adapter.InboundContext{User: "outer"}, nil)
		}()
		select {
		case <-signalConn.signal:
		case <-time.After(5 * time.Second):
			t.Fatal("inbound did not start reading the connection")
		}
		require.NoError(t, inbound.UpdateManagedUsers([]adapter.ManagedUser{{Name: "alice", Password: "secret"}}))

		_, err = clientConn.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn), "HTTP/1.1 200 Connection established\r\n")
		select {
		case metadata := <-router.connectionMetadata:
			require.Equal(t, "test", metadata.Inbound)
			require.Equal(t, C.TypeHTTP, metadata.InboundType)
			require.Equal(t, "outer", metadata.User)
			require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
		case <-time.After(5 * time.Second):
			t.Fatal("connection was not routed")
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("connection handler did not return")
		}

		// New connections must observe the updated managed users.
		serverConn2, clientConn2 := net.Pipe()
		t.Cleanup(func() {
			clientConn2.Close()
			serverConn2.Close()
		})
		done2 := make(chan struct{})
		go func() {
			defer close(done2)
			inbound.NewConnection(detourContext("outer", "raw-credential"), serverConn2, adapter.InboundContext{User: "outer"}, nil)
		}()
		request := "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic " + basicAuthCredentials("alice", "secret") + "\r\n\r\n"
		_, err = clientConn2.Write([]byte(request))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn2), "HTTP/1.1 200 Connection established\r\n")
		select {
		case metadata := <-router.connectionMetadata:
			require.Equal(t, "alice", metadata.User)
		case <-time.After(5 * time.Second):
			t.Fatal("connection was not routed")
		}
		select {
		case <-done2:
		case <-time.After(5 * time.Second):
			t.Fatal("connection handler did not return")
		}

		// Unauthenticated requests are rejected on new connections.
		serverConn3, clientConn3 := net.Pipe()
		t.Cleanup(func() {
			clientConn3.Close()
			serverConn3.Close()
		})
		done3 := make(chan struct{})
		go func() {
			defer close(done3)
			inbound.NewConnection(context.Background(), serverConn3, adapter.InboundContext{}, nil)
		}()
		_, err = clientConn3.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn3), "HTTP/1.1 407 Proxy Authentication Required\r\n")
		select {
		case <-done3:
		case <-time.After(5 * time.Second):
			t.Fatal("connection handler did not return")
		}
		select {
		case metadata := <-router.connectionMetadata:
			t.Fatalf("unauthenticated connection was routed: %+v", metadata)
		default:
		}
	})

	t.Run("usersRemovedDuringConnection", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{
			Users: []auth.User{{Username: "alice", Password: "secret"}},
		})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		serverConn, clientConn := net.Pipe()
		signalConn := newSignalReadConn(serverConn)
		t.Cleanup(func() {
			clientConn.Close()
			serverConn.Close()
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			inbound.NewConnection(detourContext("outer", "raw-credential"), signalConn, adapter.InboundContext{User: "outer"}, nil)
		}()
		select {
		case <-signalConn.signal:
		case <-time.After(5 * time.Second):
			t.Fatal("inbound did not start reading the connection")
		}
		require.NoError(t, inbound.UpdateManagedUsers(nil))

		request := "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic " + basicAuthCredentials("alice", "secret") + "\r\n\r\n"
		_, err = clientConn.Write([]byte(request))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn), "HTTP/1.1 200 Connection established\r\n")
		select {
		case metadata := <-router.connectionMetadata:
			require.Equal(t, "alice", metadata.User)
		case <-time.After(5 * time.Second):
			t.Fatal("connection was not routed")
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("connection handler did not return")
		}

		// New connections see the empty user list and ignore the stray detour credential.
		serverConn2, clientConn2 := net.Pipe()
		t.Cleanup(func() {
			clientConn2.Close()
			serverConn2.Close()
		})
		done2 := make(chan struct{})
		go func() {
			defer close(done2)
			inbound.NewConnection(detourContext("outer", "raw-credential"), serverConn2, adapter.InboundContext{User: "outer"}, nil)
		}()
		_, err = clientConn2.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn2), "HTTP/1.1 200 Connection established\r\n")
		select {
		case metadata := <-router.connectionMetadata:
			require.Equal(t, "outer", metadata.User)
		case <-time.After(5 * time.Second):
			t.Fatal("connection was not routed")
		}
		select {
		case <-done2:
		case <-time.After(5 * time.Second):
			t.Fatal("connection handler did not return")
		}
	})
}

func TestStreamUserPacketConnectionUsesSnapshot(t *testing.T) {
	router := newUserCaptureRouter()
	inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{})
	require.NoError(t, err)
	inbound := inboundInterface.(*Inbound)
	state, err := newUserState([]adapter.ManagedUser{{Name: "alice", Password: "secret"}})
	require.NoError(t, err)
	inbound.userState.Store(state)
	snapshot := state.authenticator
	require.NoError(t, inbound.UpdateManagedUsers(nil))
	require.Nil(t, inbound.userState.Load().authenticator)

	ctx := auth.ContextWithUser(context.Background(), "alice")
	inbound.streamUserPacketConnection(ctx, nil, adapter.InboundContext{User: "outer"}, nil, snapshot)
	metadata := <-router.packetMetadata
	require.Equal(t, "alice", metadata.User)
	require.Equal(t, "test", metadata.Inbound)

	inbound.streamUserPacketConnection(ctx, nil, adapter.InboundContext{User: "outer"}, nil, nil)
	metadata = <-router.packetMetadata
	require.Equal(t, "outer", metadata.User)
}
