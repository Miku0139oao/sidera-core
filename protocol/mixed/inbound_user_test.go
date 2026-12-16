package mixed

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
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	singSocks "github.com/sagernet/sing/protocol/socks"
	"github.com/sagernet/sing/protocol/socks/socks5"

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
	reportHandshakeSuccess(conn)
}

func (r *userCaptureRouter) RoutePacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.packetMetadata <- metadata
}

type localAddrConn struct {
	net.Conn
	localAddr net.Addr
}

func (c *localAddrConn) LocalAddr() net.Addr {
	return c.localAddr
}

func reportHandshakeSuccess(conn net.Conn) {
	_ = N.ReportConnHandshakeSuccess(conn, &localAddrConn{localAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080}})
}

// signalReadConn reports the first Read so tests can swap managed users after
// the inbound captured its per-connection authenticator snapshot.
type signalReadConn struct {
	net.Conn
	localAddr net.Addr
	once      sync.Once
	signal    chan struct{}
}

func newSignalReadConn(conn net.Conn) *signalReadConn {
	return &signalReadConn{Conn: conn, signal: make(chan struct{})}
}

func (c *signalReadConn) Read(p []byte) (int, error) {
	c.once.Do(func() { close(c.signal) })
	return c.Conn.Read(p)
}

func (c *signalReadConn) LocalAddr() net.Addr {
	if c.localAddr != nil {
		return c.localAddr
	}
	return c.Conn.LocalAddr()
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

func startPendingConnection(t *testing.T, inbound *Inbound, ctx context.Context, metadata adapter.InboundContext) (net.Conn, <-chan struct{}) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	signalConn := newSignalReadConn(serverConn)
	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		inbound.NewConnection(ctx, signalConn, metadata, nil)
	}()
	select {
	case <-signalConn.signal:
	case <-time.After(5 * time.Second):
		t.Fatal("inbound did not start reading the connection")
	}
	return clientConn, done
}

// startPendingPacketConnection wraps the server side of a net.Pipe so the test
// observes when NewConnection starts its first read, after the per-connection
// authenticator snapshot has been captured and before the SOCKS5 UDP ASSOCIATE
// handshake and first datagram are processed.
func startPendingPacketConnection(t *testing.T, inbound *Inbound, ctx context.Context, metadata adapter.InboundContext) (net.Conn, <-chan struct{}) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	signalConn := newSignalReadConn(serverConn)
	signalConn.localAddr = &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080}
	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		inbound.NewConnection(ctx, signalConn, metadata, nil)
	}()
	select {
	case <-signalConn.signal:
	case <-time.After(5 * time.Second):
		t.Fatal("inbound did not start reading the connection")
	}
	return clientConn, done
}

func startConnection(t *testing.T, inbound *Inbound, ctx context.Context, metadata adapter.InboundContext) (net.Conn, <-chan struct{}) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		inbound.NewConnection(ctx, serverConn, metadata, nil)
	}()
	return clientConn, done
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

func TestHTTPManagedUserHotUpdateKeepsConnectionSnapshot(t *testing.T) {
	t.Run("usersAddedDuringConnection", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		clientConn, done := startPendingConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		require.NoError(t, inbound.UpdateManagedUsers([]adapter.ManagedUser{{Name: "alice", Password: "secret"}}))
		_, err = clientConn.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn), "HTTP/1.1 200 Connection established\r\n")
		metadata := requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "test", metadata.Inbound)
		require.Equal(t, C.TypeMixed, metadata.InboundType)
		require.Equal(t, "outer", metadata.User)
		require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
		requireDone(t, done)

		// New connections must observe the updated managed users.
		clientConn2, done2 := startConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		request := "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic " + basicAuthCredentials("alice", "secret") + "\r\n\r\n"
		_, err = clientConn2.Write([]byte(request))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn2), "HTTP/1.1 200 Connection established\r\n")
		metadata = requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "alice", metadata.User)
		requireDone(t, done2)
	})

	t.Run("usersRemovedDuringConnection", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{
			Users: []auth.User{{Username: "alice", Password: "secret"}},
		})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		clientConn, done := startPendingConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		require.NoError(t, inbound.UpdateManagedUsers(nil))
		request := "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic " + basicAuthCredentials("alice", "secret") + "\r\n\r\n"
		_, err = clientConn.Write([]byte(request))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn), "HTTP/1.1 200 Connection established\r\n")
		metadata := requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "alice", metadata.User)
		requireDone(t, done)

		// New connections see the empty user list and ignore the stray detour credential.
		clientConn2, done2 := startConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		_, err = clientConn2.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
		require.NoError(t, err)
		requireHTTPResponseStatus(t, bufio.NewReader(clientConn2), "HTTP/1.1 200 Connection established\r\n")
		metadata = requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "outer", metadata.User)
		requireDone(t, done2)
	})
}

func TestSocksManagedUserHotUpdateKeepsConnectionSnapshot(t *testing.T) {
	t.Run("usersAddedDuringConnection", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		clientConn, done := startPendingConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		require.NoError(t, inbound.UpdateManagedUsers([]adapter.ManagedUser{{Name: "alice", Password: "secret"}}))
		_, err = singSocks.ClientHandshake5(clientConn, socks5.CommandConnect, M.ParseSocksaddr("example.com:443"), "", "")
		require.NoError(t, err)
		metadata := requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "test", metadata.Inbound)
		require.Equal(t, C.TypeMixed, metadata.InboundType)
		require.Equal(t, "outer", metadata.User)
		require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
		requireDone(t, done)

		// New connections must observe the updated managed users.
		clientConn2, done2 := startConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		_, err = singSocks.ClientHandshake5(clientConn2, socks5.CommandConnect, M.ParseSocksaddr("example.com:443"), "alice", "secret")
		require.NoError(t, err)
		metadata = requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "alice", metadata.User)
		requireDone(t, done2)
	})

	t.Run("usersRemovedDuringConnection", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{
			Users: []auth.User{{Username: "alice", Password: "secret"}},
		})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		clientConn, done := startPendingConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		require.NoError(t, inbound.UpdateManagedUsers(nil))
		_, err = singSocks.ClientHandshake5(clientConn, socks5.CommandConnect, M.ParseSocksaddr("example.com:443"), "alice", "secret")
		require.NoError(t, err)
		metadata := requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "alice", metadata.User)
		requireDone(t, done)

		// New connections see the empty user list and ignore the stray detour credential.
		clientConn2, done2 := startConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		_, err = singSocks.ClientHandshake5(clientConn2, socks5.CommandConnect, M.ParseSocksaddr("example.com:443"), "", "")
		require.NoError(t, err)
		metadata = requireConnectionMetadata(t, router.connectionMetadata)
		require.Equal(t, "outer", metadata.User)
		requireDone(t, done2)
	})
}

type stubPacketConn struct {
	localAddr net.Addr
}

func (c *stubPacketConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, net.ErrClosed
}

func (c *stubPacketConn) WritePacket(*buf.Buffer, M.Socksaddr) error {
	return net.ErrClosed
}

func (c *stubPacketConn) Close() error {
	return nil
}

func (c *stubPacketConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *stubPacketConn) SetDeadline(time.Time) error {
	return nil
}

func (c *stubPacketConn) SetReadDeadline(time.Time) error {
	return nil
}

func (c *stubPacketConn) SetWriteDeadline(time.Time) error {
	return nil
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

	packetConn := &stubPacketConn{localAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1080}}
	ctx := auth.ContextWithUser(context.Background(), "alice")
	inbound.streamUserPacketConnection(ctx, packetConn, adapter.InboundContext{User: "outer"}, nil, snapshot)
	metadata := <-router.packetMetadata
	require.Equal(t, "alice", metadata.User)
	require.Equal(t, "test", metadata.Inbound)

	inbound.streamUserPacketConnection(ctx, packetConn, adapter.InboundContext{User: "outer"}, nil, nil)
	metadata = <-router.packetMetadata
	require.Equal(t, "outer", metadata.User)
}

func completeUDPAssociate(t *testing.T, clientConn net.Conn, username string, password string) M.Socksaddr {
	t.Helper()
	response, err := singSocks.ClientHandshake5(clientConn, socks5.CommandUDPAssociate, M.ParseSocksaddr("127.0.0.1:0"), username, password)
	require.NoError(t, err)
	require.Equal(t, socks5.ReplyCodeSuccess, response.ReplyCode)
	require.True(t, response.Bind.IsValid())
	return response.Bind
}

func sendUDPAssociateDatagram(t *testing.T, bind M.Socksaddr) {
	t.Helper()
	udpConn, err := net.DialUDP("udp", nil, bind.UDPAddr())
	require.NoError(t, err)
	t.Cleanup(func() { udpConn.Close() })
	domain := "example.com"
	datagram := []byte{0x00, 0x00, 0x00, 0x03, byte(len(domain))}
	datagram = append(datagram, []byte(domain)...)
	datagram = append(datagram, 0x01, 0xBB, 'p', 'i', 'n', 'g')
	_, err = udpConn.Write(datagram)
	require.NoError(t, err)
}

func TestUDPAssociateManagedUserHotUpdateKeepsSnapshot(t *testing.T) {
	t.Run("usersAddedDuringHandshake", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		clientConn, done := startPendingPacketConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		require.NoError(t, inbound.UpdateManagedUsers([]adapter.ManagedUser{{Name: "alice", Password: "secret"}}))

		bind := completeUDPAssociate(t, clientConn, "", "")
		sendUDPAssociateDatagram(t, bind)

		metadata := requireConnectionMetadata(t, router.packetMetadata)
		require.Equal(t, "test", metadata.Inbound)
		require.Equal(t, C.TypeMixed, metadata.InboundType)
		require.Equal(t, "outer", metadata.User)
		require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
		require.Equal(t, M.Socksaddr{Addr: bind.Addr, Port: bind.Port}, metadata.OriginDestination)
		requireDone(t, done)
	})

	t.Run("usersRemovedDuringHandshake", func(t *testing.T) {
		router := newUserCaptureRouter()
		inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.HTTPMixedInboundOptions{
			Users: []auth.User{{Username: "alice", Password: "secret"}},
		})
		require.NoError(t, err)
		inbound := inboundInterface.(*Inbound)

		clientConn, done := startPendingPacketConnection(t, inbound, detourContext("outer", "raw-credential"), adapter.InboundContext{User: "outer"})
		require.NoError(t, inbound.UpdateManagedUsers(nil))

		bind := completeUDPAssociate(t, clientConn, "alice", "secret")
		sendUDPAssociateDatagram(t, bind)

		metadata := requireConnectionMetadata(t, router.packetMetadata)
		require.Equal(t, "test", metadata.Inbound)
		require.Equal(t, C.TypeMixed, metadata.InboundType)
		require.Equal(t, "alice", metadata.User)
		require.Equal(t, M.ParseSocksaddr("example.com:443"), metadata.Destination)
		require.Equal(t, M.Socksaddr{Addr: bind.Addr, Port: bind.Port}, metadata.OriginDestination)
		requireDone(t, done)
	})
}
