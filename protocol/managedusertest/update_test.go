// Package managedusertest checks the behavior that all inbounds with replaceable
// users have in common.
package managedusertest

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/Miku0139oao/sidera-core/protocol/anytls"
	"github.com/Miku0139oao/sidera-core/protocol/http"
	"github.com/Miku0139oao/sidera-core/protocol/mixed"
	"github.com/Miku0139oao/sidera-core/protocol/shadowsocks"
	"github.com/Miku0139oao/sidera-core/protocol/socks"
	"github.com/Miku0139oao/sidera-core/protocol/trojan"
	"github.com/Miku0139oao/sidera-core/protocol/vless"
	"github.com/Miku0139oao/sidera-core/protocol/vmess"
	trojanTransport "github.com/Miku0139oao/sidera-core/transport/trojan"
	"github.com/sagernet/sing-shadowsocks/shadowimpl"
	sVMess "github.com/sagernet/sing-vmess"
	sVLESS "github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common/auth"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	sAnyTLS "github.com/anytls/sing-anytls"
	"github.com/stretchr/testify/require"
)

const (
	aliceUUID = "3f0a9a8e-7a5c-4c0f-9a1e-0c5d4f6b7a81"
	bobUUID   = "b2f1c9d0-58e6-4f0d-8a37-6f5e1d2c3b4a"
	testWait  = 10 * time.Second
)

var (
	serverKey = base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	aliceKey  = base64.StdEncoding.EncodeToString([]byte("alice-alice-alic"))
	bobKey    = base64.StdEncoding.EncodeToString([]byte("bob-bob-bob-bob-"))

	destination = M.ParseSocksaddrHostPort("192.0.2.1", 80)
)

// blockingRouter keeps connections until the test ends, like a slow dial.
type blockingRouter struct {
	adapter.Router
	users chan string
	done  chan struct{}
}

func (r *blockingRouter) RouteConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext) error {
	r.users <- metadata.User
	<-r.done
	return conn.Close()
}

func (r *blockingRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.users <- metadata.User
	<-r.done
	N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
}

func (r *blockingRouter) RoutePacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.users <- metadata.User
	<-r.done
	N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
}

type managedInbound interface {
	adapter.TCPInjectableInbound
	adapter.ManagedUserService
}

type protocolTest struct {
	name   string
	create func(router adapter.Router) (adapter.Inbound, error)
	alice  adapter.ManagedUser
	bob    adapter.ManagedUser
	dial   func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error)
	// authenticate replaces dial for a user that is going to be rejected. The
	// AnyTLS client has a data race between writes and the peer closing.
	authenticate func(conn net.Conn, user adapter.ManagedUser) error
}

func protocolTests() []protocolTest {
	ctx := context.Background()
	logger := log.NewNOPFactory().NewLogger("")
	uuidUsers := func(name string, uuid string) adapter.ManagedUser {
		return adapter.ManagedUser{Name: name, UUID: uuid}
	}
	dialShadowsocks := func(method string, prefix string) func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error) {
		return func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error) {
			client, err := shadowimpl.FetchMethod(method, prefix+user.Password, time.Now)
			if err != nil {
				return nil, err
			}
			return client.DialEarlyConn(conn, destination), nil
		}
	}
	return []protocolTest{
		{
			name: C.TypeVLESS,
			create: func(router adapter.Router) (adapter.Inbound, error) {
				return vless.NewInbound(ctx, router, logger, "test", option.VLESSInboundOptions{
					Users: []option.VLESSUser{{Name: "alice", UUID: aliceUUID}},
				})
			},
			alice: uuidUsers("alice", aliceUUID),
			bob:   uuidUsers("bob", bobUUID),
			dial: func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error) {
				client, err := sVLESS.NewClient(user.UUID, "", logger)
				if err != nil {
					return nil, err
				}
				return client.DialEarlyConn(conn, destination)
			},
		},
		{
			name: C.TypeVMess,
			create: func(router adapter.Router) (adapter.Inbound, error) {
				return vmess.NewInbound(ctx, router, logger, "test", option.VMessInboundOptions{
					Users: []option.VMessUser{{Name: "alice", UUID: aliceUUID}},
				})
			},
			alice: uuidUsers("alice", aliceUUID),
			bob:   uuidUsers("bob", bobUUID),
			dial: func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error) {
				client, err := sVMess.NewClient(user.UUID, "auto", user.AlterID)
				if err != nil {
					return nil, err
				}
				return client.DialEarlyConn(conn, destination), nil
			},
		},
		{
			name: C.TypeTrojan,
			create: func(router adapter.Router) (adapter.Inbound, error) {
				return trojan.NewInbound(ctx, router, logger, "test", option.TrojanInboundOptions{
					Users: []option.TrojanUser{{Name: "alice", Password: "alice-password"}},
				})
			},
			alice: adapter.ManagedUser{Name: "alice", Password: "alice-password"},
			bob:   adapter.ManagedUser{Name: "bob", Password: "bob-password"},
			dial: func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error) {
				return trojanTransport.NewClientConn(conn, trojanTransport.Key(user.Password), destination), nil
			},
		},
		{
			name: C.TypeAnyTLS,
			create: func(router adapter.Router) (adapter.Inbound, error) {
				return anytls.NewInbound(ctx, router, logger, "test", option.AnyTLSInboundOptions{
					Users: []option.AnyTLSUser{{Name: "alice", Password: "alice-password"}},
				})
			},
			alice: adapter.ManagedUser{Name: "alice", Password: "alice-password"},
			bob:   adapter.ManagedUser{Name: "bob", Password: "bob-password"},
			dial: func(conn net.Conn, user adapter.ManagedUser) (net.Conn, error) {
				client, err := newAnyTLSClient(conn, user.Password)
				if err != nil {
					return nil, err
				}
				return client.CreateProxy(ctx, destination)
			},
			authenticate: func(conn net.Conn, user adapter.ManagedUser) error {
				passwordHash := sha256.Sum256([]byte(user.Password))
				_, err := conn.Write(append(passwordHash[:], 0, 0))
				return err
			},
		},
		{
			name: C.TypeShadowsocks + " 2022",
			create: func(router adapter.Router) (adapter.Inbound, error) {
				return shadowsocks.NewInbound(ctx, router, logger, "test", option.ShadowsocksInboundOptions{
					Method: "2022-blake3-aes-128-gcm", Password: serverKey,
					Users: []option.ShadowsocksUser{{Name: "alice", Password: aliceKey}},
				})
			},
			alice: adapter.ManagedUser{Name: "alice", Password: aliceKey},
			bob:   adapter.ManagedUser{Name: "bob", Password: bobKey},
			dial:  dialShadowsocks("2022-blake3-aes-128-gcm", serverKey+":"),
		},
		{
			name: C.TypeShadowsocks,
			create: func(router adapter.Router) (adapter.Inbound, error) {
				return shadowsocks.NewInbound(ctx, router, logger, "test", option.ShadowsocksInboundOptions{
					Method: "aes-128-gcm",
					Users:  []option.ShadowsocksUser{{Name: "alice", Password: "alice-password"}},
				})
			},
			alice: adapter.ManagedUser{Name: "alice", Password: "alice-password"},
			bob:   adapter.ManagedUser{Name: "bob", Password: "bob-password"},
			dial:  dialShadowsocks("aes-128-gcm", ""),
		},
	}
}

func newAnyTLSClient(conn net.Conn, password string) (*sAnyTLS.Client, error) {
	return sAnyTLS.NewClient(context.Background(), sAnyTLS.ClientConfig{
		Password:                 password,
		IdleSessionCheckInterval: time.Minute,
		IdleSessionTimeout:       time.Minute,
		DialOut: func(ctx context.Context) (net.Conn, error) {
			return conn, nil
		},
		Logger: log.NewNOPFactory().NewLogger(""),
	})
}

func newTestInbound(t *testing.T, create func(router adapter.Router) (adapter.Inbound, error)) (managedInbound, *blockingRouter) {
	t.Helper()
	router := &blockingRouter{users: make(chan string, 16), done: make(chan struct{})}
	t.Cleanup(func() { close(router.done) })
	created, err := create(router)
	require.NoError(t, err)
	return created.(managedInbound), router
}

func connect(t *testing.T, inbound managedInbound) net.Conn {
	t.Helper()
	// Unlike net.Pipe, TCP does not couple the writes of one side with the reads
	// of the other.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	client, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	server, err := listener.Accept()
	require.NoError(t, err)
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	go inbound.NewConnection(context.Background(), server, adapter.InboundContext{
		Source: M.SocksaddrFromNet(server.RemoteAddr()),
	}, func(error) {})
	return client
}

func update(t *testing.T, inbound managedInbound, users ...adapter.ManagedUser) {
	t.Helper()
	result := make(chan error, 1)
	go func() {
		result <- inbound.UpdateManagedUsers(users)
	}()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(testWait):
		t.Fatal("updating users is blocked by a connection")
	}
}

func requireUser(t *testing.T, router *blockingRouter, expected string) {
	t.Helper()
	select {
	case user := <-router.users:
		require.Equal(t, expected, user)
	case <-time.After(testWait):
		t.Fatal("connection of ", expected, " was not routed")
	}
}

func TestUpdateIsNotBlockedByConnections(t *testing.T) {
	for _, test := range protocolTests() {
		t.Run(test.name, func(t *testing.T) {
			inbound, router := newTestInbound(t, test.create)

			idleConn := connect(t, inbound)
			activeConn, err := test.dial(connect(t, inbound), test.alice)
			require.NoError(t, err)
			_, err = activeConn.Write([]byte("hello"))
			require.NoError(t, err)
			requireUser(t, router, "alice")

			update(t, inbound, test.bob)
			require.Equal(t, []adapter.ManagedUser{test.bob}, inbound.ManagedUsers())

			bobConn, err := test.dial(connect(t, inbound), test.bob)
			require.NoError(t, err)
			_, err = bobConn.Write([]byte("hello"))
			require.NoError(t, err)
			requireUser(t, router, "bob")

			// The user has been removed, so the connection must be closed.
			aliceConn := connect(t, inbound)
			if test.authenticate != nil {
				require.NoError(t, test.authenticate(aliceConn, test.alice))
			} else {
				aliceProtocolConn, err := test.dial(aliceConn, test.alice)
				if err == nil {
					_, _ = aliceProtocolConn.Write([]byte("hello")) // May already be closed.
				}
			}
			_ = aliceConn.SetReadDeadline(time.Now().Add(testWait))
			_, err = aliceConn.Read(make([]byte, 1))
			require.Error(t, err)
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Empty(t, router.users)
			require.NoError(t, idleConn.Close())
		})
	}
}

func TestVMessLegacyUserAddedAfterStart(t *testing.T) {
	for _, test := range protocolTests() {
		if test.name != C.TypeVMess {
			continue
		}
		inbound, router := newTestInbound(t, test.create)
		legacyBob := test.bob
		legacyBob.AlterID = 4
		update(t, inbound, test.alice, legacyBob)
		conn, err := test.dial(connect(t, inbound), legacyBob)
		require.NoError(t, err)
		_, err = conn.Write([]byte("hello"))
		require.NoError(t, err)
		requireUser(t, router, "bob")
		return
	}
	t.Fatal("missing VMess test")
}

func TestAnyTLSSessionOfRemovedUserCannotOpenStreams(t *testing.T) {
	for _, test := range protocolTests() {
		if test.name != C.TypeAnyTLS {
			continue
		}
		router := &blockingRouter{users: make(chan string, 16), done: make(chan struct{})}
		close(router.done) // Finish streams at once, so that the session is reused.
		created, err := test.create(router)
		require.NoError(t, err)
		inbound := created.(managedInbound)

		client, err := newAnyTLSClient(connect(t, inbound), test.alice.Password)
		require.NoError(t, err)
		defer client.Close()
		openStream := func() {
			stream, err := client.CreateProxy(context.Background(), destination)
			require.NoError(t, err)
			_, _ = stream.Write([]byte("hello"))
			_, err = stream.Read(make([]byte, 1))
			require.Error(t, err)
			_ = stream.Close()
		}
		openStream()
		requireUser(t, router, "alice")
		update(t, inbound, test.bob)
		openStream()
		require.Empty(t, router.users)
		return
	}
	t.Fatal("missing AnyTLS test")
}

func TestStaticUsersMayShareNames(t *testing.T) {
	ctx := context.Background()
	logger := log.NewNOPFactory().NewLogger("")
	users := []auth.User{{Username: "alice", Password: "first"}, {Username: "alice", Password: "second"}, {Username: "bob"}}
	for name, create := range map[string]func(router adapter.Router) (adapter.Inbound, error){
		C.TypeSOCKS: func(router adapter.Router) (adapter.Inbound, error) {
			return socks.NewInbound(ctx, router, logger, "test", option.SocksInboundOptions{Users: users})
		},
		C.TypeHTTP: func(router adapter.Router) (adapter.Inbound, error) {
			return http.NewInbound(ctx, router, logger, "test", option.HTTPMixedInboundOptions{Users: users})
		},
		C.TypeMixed: func(router adapter.Router) (adapter.Inbound, error) {
			return mixed.NewInbound(ctx, router, logger, "test", option.HTTPMixedInboundOptions{Users: users})
		},
	} {
		t.Run(name, func(t *testing.T) {
			inbound, _ := newTestInbound(t, create)
			require.Len(t, inbound.ManagedUsers(), len(users))
			// Management clients address users by name.
			require.Error(t, inbound.UpdateManagedUsers(inbound.ManagedUsers()))
		})
	}
}

// deadlineConn remembers the last read deadline.
type deadlineConn struct {
	net.Conn
	deadline atomic.Pointer[time.Time]
}

func (c *deadlineConn) SetReadDeadline(deadline time.Time) error {
	c.deadline.Store(&deadline)
	return c.Conn.SetReadDeadline(deadline)
}

func TestHandshakeDeadlineIsCleared(t *testing.T) {
	ctx := context.Background()
	logger := log.NewNOPFactory().NewLogger("")
	createTrojanFallback := func(router adapter.Router) (adapter.Inbound, error) {
		return trojan.NewInbound(ctx, router, logger, "test", option.TrojanInboundOptions{
			Users:    []option.TrojanUser{{Name: "alice", Password: "alice-password"}},
			Fallback: &option.ServerOptions{Server: "192.0.2.1", ServerPort: 80},
		})
	}
	type deadlineTest struct {
		name   string
		create func(router adapter.Router) (adapter.Inbound, error)
		user   string
		send   func(conn net.Conn) error
	}
	tests := []deadlineTest{
		{"trojan fallback", createTrojanFallback, "", func(conn net.Conn) error {
			_, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: example.com\r\nUser-Agent: a-regular-browser\r\nAccept: */*\r\n\r\n"))
			return err
		}},
		{"trojan packet", createTrojanFallback, "alice", func(conn net.Conn) error {
			client := trojanTransport.NewClientPacketConn(conn, trojanTransport.Key("alice-password"))
			_, err := client.WriteTo([]byte("hello"), destination)
			return err
		}},
	}
	for _, test := range protocolTests() {
		switch test.name {
		case C.TypeVLESS:
			tests = append(tests, deadlineTest{"vless packet", test.create, "alice", func(conn net.Conn) error {
				client, err := sVLESS.NewClient(aliceUUID, "", logger)
				if err != nil {
					return err
				}
				packetConn, err := client.DialEarlyPacketConn(conn, destination)
				if err != nil {
					return err
				}
				_, err = packetConn.Write([]byte("hello"))
				return err
			}})
		case C.TypeVMess:
			tests = append(tests, deadlineTest{"vmess packet", test.create, "alice", func(conn net.Conn) error {
				client, err := sVMess.NewClient(aliceUUID, "auto", 0)
				if err != nil {
					return err
				}
				_, err = client.DialEarlyPacketConn(conn, destination).Write([]byte("hello"))
				return err
			}})
		}
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			inbound, router := newTestInbound(t, test.create)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer listener.Close()
			client, err := net.Dial("tcp", listener.Addr().String())
			require.NoError(t, err)
			defer client.Close()
			accepted, err := listener.Accept()
			require.NoError(t, err)
			defer accepted.Close()
			server := &deadlineConn{Conn: accepted}
			go inbound.NewConnection(ctx, server, adapter.InboundContext{
				Source: M.SocksaddrFromNet(accepted.RemoteAddr()),
			}, func(error) {})
			require.NoError(t, test.send(client))
			requireUser(t, router, test.user)
			deadline := server.deadline.Load()
			require.NotNil(t, deadline, "the handshake must be limited")
			require.True(t, deadline.IsZero(), "the deadline must not outlive the handshake")
		})
	}
}
