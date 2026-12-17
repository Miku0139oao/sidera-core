package route

import (
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"

	"github.com/stretchr/testify/require"
)

func TestHijackDNSStreamClosesOnClosedConnection(t *testing.T) {
	t.Parallel()
	router := &Router{logger: log.NewNOPFactory().Logger()}
	conn := &handshakeTestRecordingConn{}
	require.NoError(t, router.hijackDNSStream(t.Context(), conn, adapter.InboundContext{}))
	conn.access.Lock()
	closed := conn.closed
	conn.access.Unlock()
	require.True(t, closed)
}

func TestHijackDNSStreamReturnsNonClosedError(t *testing.T) {
	t.Parallel()
	router := &Router{logger: log.NewNOPFactory().Logger()}
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	result := make(chan error, 1)
	go func() {
		result <- router.hijackDNSStream(t.Context(), serverConn, adapter.InboundContext{})
	}()
	_, err := clientConn.Write([]byte{0, 0})
	require.NoError(t, err)
	select {
	case err = <-result:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("hijackDNSStream did not return")
	}
}
