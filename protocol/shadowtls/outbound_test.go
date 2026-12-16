package shadowtls

import (
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestVersion3StandardTLSHandshakeTimeout(t *testing.T) {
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
	outbound, err := NewOutbound(t.Context(), nil, logger.NOP(), "test", option.ShadowTLSOutboundOptions{
		ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: port},
		Version:       3,
		Password:      "password",
		OutboundTLSOptionsContainer: option.OutboundTLSOptionsContainer{
			TLS: &option.OutboundTLSOptions{
				Enabled:          true,
				ServerName:       "example.com",
				Insecure:         true,
				HandshakeTimeout: badoption.Duration(200 * time.Millisecond),
			},
		},
	})
	require.NoError(t, err)
	start := time.Now()
	dialResult := make(chan error, 1)
	go func() {
		conn, dialErr := outbound.DialContext(t.Context(), "tcp", M.Socksaddr{Fqdn: "example.com", Port: 443})
		if conn != nil {
			conn.Close()
		}
		dialResult <- dialErr
	}()
	var serverConn net.Conn
	select {
	case serverConn = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("outbound did not connect to test server")
	}
	defer serverConn.Close()
	select {
	case err = <-dialResult:
	case <-time.After(5 * time.Second):
		t.Fatal("ShadowTLS v3 standard TLS handshake did not honor handshake timeout")
	}
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
}
