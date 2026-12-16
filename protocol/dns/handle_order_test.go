package dns

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type orderRecordingPacketConn struct {
	access    sync.Mutex
	responses []uint16
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *orderRecordingPacketConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	<-c.closed
	return M.Socksaddr{}, net.ErrClosed
}

func (c *orderRecordingPacketConn) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	message := new(mDNS.Msg)
	err := message.Unpack(buffer.Bytes())
	buffer.Release()
	if err != nil {
		return err
	}
	c.access.Lock()
	c.responses = append(c.responses, message.Id)
	c.access.Unlock()
	return nil
}

func (c *orderRecordingPacketConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}
func (c *orderRecordingPacketConn) LocalAddr() net.Addr              { return &net.UDPAddr{} }
func (c *orderRecordingPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *orderRecordingPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *orderRecordingPacketConn) SetWriteDeadline(time.Time) error { return nil }

func TestNewDNSPacketConnectionKeepsCachedPacketOrder(t *testing.T) {
	t.Parallel()
	router := &fakeStreamDNSRouter{queries: make(chan streamDNSQuery, 2)}
	conn := &orderRecordingPacketConn{closed: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- NewDNSPacketConnection(context.Background(), router, conn, []*N.PacketBuffer{
			newCachedQueryPacket(t, 1),
			newCachedQueryPacket(t, 2),
		}, adapter.InboundContext{})
	}()

	first := <-router.queries
	second := <-router.queries
	require.Equal(t, uint16(1), first.message.Id, "first cached packet must be handled first")
	require.Equal(t, uint16(2), second.message.Id)
	for _, query := range []streamDNSQuery{first, second} {
		response := new(mDNS.Msg)
		response.SetReply(query.message)
		query.callback(response, nil)
	}

	conn.access.Lock()
	responseIDs := append([]uint16(nil), conn.responses...)
	conn.access.Unlock()
	require.Equal(t, []uint16{1, 2}, responseIDs)
	conn.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("NewDNSPacketConnection did not return after connection close")
	}
}
