package mixed

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	"github.com/stretchr/testify/require"
)

func testListenPort(t *testing.T) uint16 {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint16(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())
	return port
}

func TestUnauthenticatedConnectKeepsErrorResponse(t *testing.T) {
	port := testListenPort(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inbound, err := NewInbound(ctx, nil, logger.NOP(), "test", option.HTTPMixedInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:     common.Ptr(badoption.Addr(netip.MustParseAddr("127.0.0.1"))),
			ListenPort: port,
		},
		Users: []auth.User{{Username: "user", Password: "password"}},
	})
	require.NoError(t, err)
	require.NoError(t, inbound.Start(adapter.StartStateStart))
	defer inbound.Close()
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = conn.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"))
	require.NoError(t, err)
	// Let the server finish writing the rejection and close its side. A reset
	// close would discard the unread response on some platforms.
	time.Sleep(100 * time.Millisecond)
	reader := bufio.NewReader(conn)
	statusLine, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "HTTP/1.1 407 Proxy Authentication Required\r\n", statusLine)
	var headers []string
	for {
		line, readErr := reader.ReadString('\n')
		require.NoError(t, readErr)
		if line == "\r\n" {
			break
		}
		headers = append(headers, line)
	}
	require.Contains(t, strings.Join(headers, ""), "Proxy-Authenticate: Basic realm=")
}
