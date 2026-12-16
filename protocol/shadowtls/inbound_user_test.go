package shadowtls

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

const (
	tlsRecordHandshake        = 0x16
	tlsRecordChangeCipherSpec = 0x14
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

func requireDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("connection handler did not return")
	}
}

func buildTLSRecord(recordType byte, payload []byte) []byte {
	record := make([]byte, 5+len(payload))
	record[0] = recordType
	record[1] = 0x03
	record[2] = 0x03
	binary.BigEndian.PutUint16(record[3:5], uint16(len(payload)))
	copy(record[5:], payload)
	return record
}

func readTLSRecord(conn net.Conn) (byte, []byte, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, nil, err
	}
	payload := make([]byte, binary.BigEndian.Uint16(header[3:5]))
	if _, err := io.ReadFull(conn, payload); err != nil {
		return 0, nil, err
	}
	return header[0], payload, nil
}

func testTLSHandshakeFrames() []byte {
	frames := buildTLSRecord(tlsRecordHandshake, []byte{0x01, 0x00, 0x00, 0x00})
	frames = append(frames, buildTLSRecord(tlsRecordChangeCipherSpec, []byte{0x01})...)
	frames = append(frames, buildTLSRecord(tlsRecordHandshake, []byte{0x00, 0x00, 0x00, 0x00})...)
	return frames
}

// startFakeHandshakeServer mimics the TLS peer ShadowTLS relays during its v1
// handshake: one ClientHello frame in, then ServerHello, ChangeCipherSpec and
// Finished frames out.
func startFakeHandshakeServer(t *testing.T) uint16 {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan struct{})
	t.Cleanup(func() {
		listener.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("fake handshake server did not exit")
		}
	})
	response := testTLSHandshakeFrames()
	go func() {
		defer close(done)
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		_, _, readErr := readTLSRecord(conn)
		if readErr != nil {
			return
		}
		_, _ = conn.Write(response)
		_, _ = io.Copy(io.Discard, conn)
	}()
	return uint16(listener.Addr().(*net.TCPAddr).Port)
}

func TestNewConnectionPropagatesDetourUser(t *testing.T) {
	var (
		router     = newUserCaptureRouter()
		listenPort = startFakeHandshakeServer(t)
	)
	inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.ShadowTLSInboundOptions{
		Version:  1,
		Password: "password",
		Handshake: option.ShadowTLSHandshakeOptions{
			ServerOptions: option.ServerOptions{
				Server:     "127.0.0.1",
				ServerPort: listenPort,
			},
		},
		ListenOptions: option.ListenOptions{Detour: "detour-tag"},
	})
	require.NoError(t, err)
	inbound := inboundInterface.(*Inbound)

	source := M.ParseSocksaddr("127.0.0.1:12345")
	destination := M.ParseSocksaddr("example.com:443")
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		inbound.NewConnection(context.Background(), serverConn, adapter.InboundContext{
			User:        "outer",
			Source:      source,
			Destination: destination,
		}, nil)
	}()

	frames := testTLSHandshakeFrames()
	writeDone := make(chan error, 1)
	go func() {
		_, writeErr := clientConn.Write(frames)
		writeDone <- writeErr
	}()
	serverFrames := make([]byte, len(frames))
	_, err = io.ReadFull(clientConn, serverFrames)
	require.NoError(t, err)
	require.NoError(t, <-writeDone)
	require.Equal(t, frames, serverFrames)

	metadata := requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "outer", metadata.User)
	require.Equal(t, "test", metadata.Inbound)
	require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck
	require.Equal(t, source, metadata.Source)
	require.Equal(t, destination, metadata.Destination)
	requireDone(t, done)
}

func TestNewConnectionExUserPrecedence(t *testing.T) {
	router := newUserCaptureRouter()
	inboundInterface, err := NewInbound(context.Background(), router, logger.NOP(), "test", option.ShadowTLSInboundOptions{
		Version:  1,
		Password: "password",
		Handshake: option.ShadowTLSHandshakeOptions{
			ServerOptions: option.ServerOptions{
				Server:     "127.0.0.1",
				ServerPort: 1,
			},
		},
		ListenOptions: option.ListenOptions{Detour: "detour-tag"},
	})
	require.NoError(t, err)
	inbound := inboundInterface.(*Inbound)

	source := M.ParseSocksaddr("127.0.0.1:12345")
	destination := M.ParseSocksaddr("example.com:443")
	detourCtx := adapter.WithContext(context.Background(), &adapter.InboundContext{User: "outer"})
	(*inboundHandler)(inbound).NewConnectionEx(detourCtx, nil, source, destination, nil)
	metadata := requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "outer", metadata.User)
	require.Equal(t, "detour-tag", metadata.InboundDetour) //nolint:staticcheck

	authCtx := auth.ContextWithUser(detourCtx, "alice")
	(*inboundHandler)(inbound).NewConnectionEx(authCtx, nil, source, destination, nil)
	metadata = requireConnectionMetadata(t, router.connectionMetadata)
	require.Equal(t, "alice", metadata.User)
}
