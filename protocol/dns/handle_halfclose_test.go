package dns

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestNewDNSConnectionAnswersHalfClosedClient(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	router := &fakeStreamDNSRouter{queries: make(chan streamDNSQuery, 1)}
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		_ = NewDNSConnection(context.Background(), router, conn, adapter.InboundContext{})
		conn.Close()
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer client.Close()
	message := new(mDNS.Msg)
	message.SetQuestion("half.example.", mDNS.TypeA)
	raw, err := message.Pack()
	require.NoError(t, err)
	_, err = client.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(raw))), raw...))
	require.NoError(t, err)
	require.NoError(t, client.(*net.TCPConn).CloseWrite())

	query := <-router.queries
	time.Sleep(50 * time.Millisecond)
	response := new(mDNS.Msg)
	response.SetReply(query.message)
	query.callback(response, nil)
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	content, err := io.ReadAll(client)
	require.NoError(t, err)
	require.Greater(t, len(content), 2, "the connection was closed before the response")
}
