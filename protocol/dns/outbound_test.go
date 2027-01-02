package dns

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type handshakeTestConn struct {
	net.Conn
	handshakeCalls atomic.Int32
	handshakeReady chan struct{}
	handshakeOnce  sync.Once
}

func (c *handshakeTestConn) HandshakeSuccess() error {
	c.handshakeCalls.Add(1)
	c.handshakeOnce.Do(func() { close(c.handshakeReady) })
	return nil
}

func newTestOutbound(router adapter.DNSRouter) *Outbound {
	return &Outbound{router: router, logger: log.NewNOPFactory().Logger()}
}

func TestOutboundNewConnectionReportsHandshakeSuccess(t *testing.T) {
	t.Parallel()
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	router := &fakeStreamDNSRouter{queries: make(chan streamDNSQuery, 1)}
	conn := &handshakeTestConn{Conn: serverConn, handshakeReady: make(chan struct{})}
	outbound := newTestOutbound(router)
	closeErrCh := make(chan error, 1)
	go func() {
		outbound.NewConnection(context.Background(), conn, adapter.InboundContext{}, func(err error) {
			closeErrCh <- err
		})
	}()

	select {
	case <-conn.handshakeReady:
	case <-time.After(time.Second):
		t.Fatal("NewConnection did not report handshake success")
	}
	require.Equal(t, int32(1), conn.handshakeCalls.Load())

	message := new(mDNS.Msg)
	message.SetQuestion("lazy.example.", mDNS.TypeA)
	raw, err := message.Pack()
	require.NoError(t, err)
	_, err = clientConn.Write(binary.BigEndian.AppendUint16(nil, uint16(len(raw))))
	require.NoError(t, err)
	_, err = clientConn.Write(raw)
	require.NoError(t, err)
	var query streamDNSQuery
	select {
	case query = <-router.queries:
	case <-time.After(time.Second):
		t.Fatal("NewConnection did not read the DNS query")
	}
	clientConn.Close()
	// The query may still be answered after the client stopped sending.
	query.callback(nil, context.Canceled)
	select {
	case closeErr := <-closeErrCh:
		require.Error(t, closeErr)
	case <-time.After(time.Second):
		t.Fatal("onClose was not called")
	}
}

type handshakeTestPacketConn struct {
	handshakeCalls atomic.Int32
	readPacketErr  error
}

func (c *handshakeTestPacketConn) HandshakeSuccess() error {
	c.handshakeCalls.Add(1)
	return nil
}

func (c *handshakeTestPacketConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, c.readPacketErr
}

func (c *handshakeTestPacketConn) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	buffer.Release()
	return nil
}

func (c *handshakeTestPacketConn) Close() error                     { return nil }
func (c *handshakeTestPacketConn) LocalAddr() net.Addr              { return &net.UDPAddr{} }
func (c *handshakeTestPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *handshakeTestPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *handshakeTestPacketConn) SetWriteDeadline(time.Time) error { return nil }

func TestOutboundNewPacketConnectionHonorsCloseHandler(t *testing.T) {
	t.Parallel()
	conn := &handshakeTestPacketConn{readPacketErr: io.ErrUnexpectedEOF}
	router := &fakeStreamDNSRouter{queries: make(chan streamDNSQuery, 1)}
	outbound := newTestOutbound(router)
	onCloseCalls := make(chan error, 2)
	outbound.NewPacketConnection(context.Background(), conn, adapter.InboundContext{}, func(err error) {
		onCloseCalls <- err
	})
	require.Equal(t, int32(1), conn.handshakeCalls.Load())
	select {
	case closeErr := <-onCloseCalls:
		require.Error(t, closeErr)
	case <-time.After(time.Second):
		t.Fatal("onClose was not called")
	}
	select {
	case extraErr := <-onCloseCalls:
		t.Fatalf("onClose called more than once: %v", extraErr)
	default:
	}
}
