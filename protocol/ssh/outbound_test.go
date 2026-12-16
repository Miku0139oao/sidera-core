package ssh

import (
	"context"
	"net"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	"github.com/stretchr/testify/require"
)

func TestConnectTimeoutWithoutServerBanner(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		serverConn, acceptErr := listener.Accept()
		if acceptErr == nil {
			accepted <- serverConn
		}
	}()
	port := uint16(listener.Addr().(*net.TCPAddr).Port)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	outbound, err := NewOutbound(ctx, nil, logger.NOP(), "test", option.SSHOutboundOptions{
		ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: port},
		User:          "root",
		Password:      "password",
	})
	require.NoError(t, err)
	start := time.Now()
	_, err = outbound.DialContext(context.Background(), "tcp", M.Socksaddr{Fqdn: "example.com", Port: 22})
	require.Error(t, err)
	require.Less(t, time.Since(start), 2*time.Second)
	concrete := outbound.(*Outbound)
	concrete.clientAccess.Lock()
	require.Nil(t, concrete.client)
	require.Nil(t, concrete.clientConn)
	concrete.clientAccess.Unlock()
	select {
	case serverConn := <-accepted:
		_ = serverConn.Close()
	default:
	}
}
