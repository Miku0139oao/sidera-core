package dns

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type streamDNSQuery struct {
	message  *mDNS.Msg
	callback func(response *mDNS.Msg, err error)
}

type fakeStreamDNSRouter struct {
	queries chan streamDNSQuery
}

func (r *fakeStreamDNSRouter) Start(adapter.StartStage) error { return nil }
func (r *fakeStreamDNSRouter) Close() error                   { return nil }
func (r *fakeStreamDNSRouter) Exchange(context.Context, *mDNS.Msg, adapter.DNSQueryOptions) (*mDNS.Msg, error) {
	return nil, nil
}

func (r *fakeStreamDNSRouter) ExchangeAsync(_ context.Context, message *mDNS.Msg, _ adapter.DNSQueryOptions, callback func(response *mDNS.Msg, err error)) {
	r.queries <- streamDNSQuery{message: message, callback: callback}
}

func (r *fakeStreamDNSRouter) Lookup(context.Context, string, adapter.DNSQueryOptions) ([]netip.Addr, error) {
	return nil, nil
}
func (r *fakeStreamDNSRouter) ClearCache() {}
func (r *fakeStreamDNSRouter) LookupReverseMapping(netip.Addr) (string, bool) {
	return "", false
}
func (r *fakeStreamDNSRouter) LookupECHPublicName(string) string { return "" }
func (r *fakeStreamDNSRouter) ResetNetwork()                     {}

func recordWriteOverlap(inFlight, maxInFlight *atomic.Int32) {
	current := inFlight.Add(1)
	for {
		maximum := maxInFlight.Load()
		if current <= maximum || maxInFlight.CompareAndSwap(maximum, current) {
			break
		}
	}
}

type writeOverlapConn struct {
	net.Conn
	delay       time.Duration
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

func (c *writeOverlapConn) Write(payload []byte) (int, error) {
	recordWriteOverlap(&c.inFlight, &c.maxInFlight)
	time.Sleep(c.delay)
	defer c.inFlight.Add(-1)
	return c.Conn.Write(payload)
}

func TestNewDNSConnectionSerializesConcurrentWrites(t *testing.T) {
	t.Parallel()
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	router := &fakeStreamDNSRouter{queries: make(chan streamDNSQuery, 2)}
	server := &writeOverlapConn{Conn: serverConn, delay: 20 * time.Millisecond}
	done := make(chan error, 1)
	go func() {
		done <- NewDNSConnection(context.Background(), router, server, adapter.InboundContext{})
	}()

	type readFrame struct {
		message *mDNS.Msg
		err     error
	}
	frames := make(chan readFrame, 2)
	go func() {
		for range 2 {
			var length uint16
			if err := binary.Read(clientConn, binary.BigEndian, &length); err != nil {
				frames <- readFrame{err: err}
				return
			}
			body := make([]byte, length)
			if _, err := io.ReadFull(clientConn, body); err != nil {
				frames <- readFrame{err: err}
				return
			}
			message := new(mDNS.Msg)
			if err := message.Unpack(body); err != nil {
				frames <- readFrame{err: err}
				return
			}
			frames <- readFrame{message: message}
		}
	}()

	var queries []streamDNSQuery
	for index := 0; index < 2; index++ {
		message := new(mDNS.Msg)
		message.SetQuestion("pipelined.example.", mDNS.TypeA)
		message.Id = uint16(index + 1)
		raw, err := message.Pack()
		require.NoError(t, err)
		_, err = clientConn.Write(binary.BigEndian.AppendUint16(nil, uint16(len(raw))))
		require.NoError(t, err)
		_, err = clientConn.Write(raw)
		require.NoError(t, err)
		queries = append(queries, <-router.queries)
	}

	var callbacks sync.WaitGroup
	for _, query := range queries {
		callbacks.Add(1)
		go func() {
			defer callbacks.Done()
			response := new(mDNS.Msg)
			response.SetReply(query.message)
			query.callback(response, nil)
		}()
	}
	callbacks.Wait()

	var ids []uint16
	for range 2 {
		select {
		case frame := <-frames:
			require.NoError(t, frame.err)
			require.NotNil(t, frame.message)
			ids = append(ids, frame.message.Id)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for DNS responses")
		}
	}
	require.ElementsMatch(t, []uint16{1, 2}, ids)
	clientConn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("NewDNSConnection did not return after connection close")
	}
	require.Equal(t, int32(1), server.maxInFlight.Load())
}

type writeOverlapPacketConn struct {
	delay       time.Duration
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	writes      atomic.Int32
	closed      chan struct{}
	closeOnce   sync.Once
}

func newWriteOverlapPacketConn(delay time.Duration) *writeOverlapPacketConn {
	return &writeOverlapPacketConn{delay: delay, closed: make(chan struct{})}
}

func (c *writeOverlapPacketConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	<-c.closed
	return M.Socksaddr{}, net.ErrClosed
}

func (c *writeOverlapPacketConn) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	recordWriteOverlap(&c.inFlight, &c.maxInFlight)
	time.Sleep(c.delay)
	c.inFlight.Add(-1)
	c.writes.Add(1)
	buffer.Release()
	return nil
}

func (c *writeOverlapPacketConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}
func (c *writeOverlapPacketConn) LocalAddr() net.Addr              { return &net.UDPAddr{} }
func (c *writeOverlapPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *writeOverlapPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *writeOverlapPacketConn) SetWriteDeadline(time.Time) error { return nil }

func newCachedQueryPacket(t *testing.T, id uint16) *N.PacketBuffer {
	t.Helper()
	message := new(mDNS.Msg)
	message.SetQuestion("cached.example.", mDNS.TypeA)
	message.Id = id
	raw, err := message.Pack()
	require.NoError(t, err)
	buffer := buf.NewSize(len(raw))
	buffer.Write(raw)
	return &N.PacketBuffer{
		Buffer:      buffer,
		Destination: M.Socksaddr{Fqdn: "dns.example", Port: 53},
	}
}

func TestNewDNSPacketConnectionSerializesConcurrentWrites(t *testing.T) {
	t.Parallel()
	router := &fakeStreamDNSRouter{queries: make(chan streamDNSQuery, 2)}
	conn := newWriteOverlapPacketConn(20 * time.Millisecond)
	done := make(chan error, 1)
	go func() {
		done <- NewDNSPacketConnection(context.Background(), router, conn, []*N.PacketBuffer{
			newCachedQueryPacket(t, 1),
			newCachedQueryPacket(t, 2),
		}, adapter.InboundContext{})
	}()

	queries := []streamDNSQuery{<-router.queries, <-router.queries}
	var callbacks sync.WaitGroup
	for _, query := range queries {
		callbacks.Add(1)
		go func() {
			defer callbacks.Done()
			response := new(mDNS.Msg)
			response.SetReply(query.message)
			query.callback(response, nil)
		}()
	}
	callbacks.Wait()

	require.Eventually(t, func() bool {
		return conn.writes.Load() == 2
	}, 2*time.Second, 10*time.Millisecond)
	conn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("NewDNSPacketConnection did not return after connection close")
	}
	require.Equal(t, int32(1), conn.maxInFlight.Load())
}
