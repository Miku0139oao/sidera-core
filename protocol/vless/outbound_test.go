package vless

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestEncryptionHandshakeContextFollowsCancellation(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	handshakeCtx, cancelHandshake := encryptionHandshakeContext(parent)
	cancelParent()
	select {
	case <-handshakeCtx.Done():
		require.ErrorIs(t, handshakeCtx.Err(), context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("encryption handshake context was not canceled")
	}
	cancelHandshake()
}

func TestImportedXrayVisionRejectsUDP443(t *testing.T) {
	dialer := &vlessDialer{xrayVisionRejectUDP443: true}
	destination := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443}
	_, err := dialer.DialContext(t.Context(), "udp", destination)
	require.ErrorContains(t, err, "rejects UDP/443")
	_, err = dialer.ListenPacket(t.Context(), destination)
	require.ErrorContains(t, err, "rejects UDP/443")
}

func TestXrayCompatiblePacketEncoding(t *testing.T) {
	dialer := &vlessDialer{xudp: true, xrayPacketEncoding: true}
	require.False(t, dialer.useXUDP(M.Socksaddr{Port: 53}))
	require.False(t, dialer.useXUDP(M.Socksaddr{Port: 443}))
	require.True(t, dialer.useXUDP(M.Socksaddr{Port: 1234}))

	dialer.xrayPacketEncoding = false
	require.True(t, dialer.useXUDP(M.Socksaddr{Port: 53}))
}

func TestDisabledTLSDialsPlaintext(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr == nil {
			accepted <- conn
		}
	}()
	port := uint16(listener.Addr().(*net.TCPAddr).Port)
	outbound, err := NewOutbound(t.Context(), nil, logger.NOP(), "test", option.VLESSOutboundOptions{
		ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: port},
		UUID:          "11111111-2222-3333-4444-555555555555",
		OutboundTLSOptionsContainer: option.OutboundTLSOptionsContainer{
			TLS: &option.OutboundTLSOptions{Enabled: false},
		},
	})
	require.NoError(t, err)
	conn, err := outbound.DialContext(t.Context(), "tcp", M.Socksaddr{Fqdn: "example.com", Port: 443})
	require.NoError(t, err)
	defer conn.Close()
	select {
	case serverConn := <-accepted:
		defer serverConn.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("plaintext connection was not dialed")
	}
}
