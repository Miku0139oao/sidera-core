//go:build with_cloudflared

package cloudflare

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/stretchr/testify/require"
)

type closeDelimitedRouter struct {
	adapter.Router
	originAddr string
}

func (r *closeDelimitedRouter) RouteConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	remoteConn, err := net.Dial("tcp", r.originAddr)
	if err != nil {
		N.CloseOnHandshakeFailure(conn, onClose, err)
		return
	}
	var waitGroup sync.WaitGroup
	waitGroup.Add(2)
	var firstErr error
	var access sync.Mutex
	record := func(err error) {
		if err == nil {
			return
		}
		access.Lock()
		if firstErr == nil {
			firstErr = err
		}
		access.Unlock()
	}
	go func() {
		defer waitGroup.Done()
		_, copyErr := io.Copy(remoteConn, conn)
		record(copyErr)
		if copyErr != nil {
			_ = conn.Close()
			_ = remoteConn.Close()
		} else {
			_ = remoteConn.Close()
		}
	}()
	go func() {
		defer waitGroup.Done()
		_, copyErr := io.Copy(conn, remoteConn)
		record(copyErr)
		if copyErr != nil {
			_ = conn.Close()
			_ = remoteConn.Close()
		} else {
			_ = conn.Close()
		}
	}()
	waitGroup.Wait()
	if onClose != nil {
		onClose(firstErr)
	}
	_ = remoteConn.Close()
	_ = conn.Close()
}

func TestRouterDialerOriginResponseDelimitedByClose(t *testing.T) {
	origin, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer origin.Close()
	go func() {
		conn, acceptErr := origin.Accept()
		if acceptErr != nil {
			return
		}
		reader := bufio.NewReader(conn)
		for {
			line, readErr := reader.ReadString('\n')
			if readErr != nil || line == "\r\n" {
				break
			}
		}
		_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nhello world"))
		_ = conn.Close()
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialer := &routerDialer{
		ctx:    ctx,
		router: &closeDelimitedRouter{originAddr: origin.Addr().String()},
		tag:    "test",
	}
	conn, err := dialer.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{Fqdn: "example.com", Port: 80})
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte("GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"))
	require.NoError(t, err)
	response, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nhello world", string(response))
}
