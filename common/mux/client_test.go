package mux

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type muxTestDialer struct {
	dials atomic.Int32

	access sync.Mutex
	conns  []*muxTestConn
}

func (d *muxTestDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.dials.Add(1)
	conn := &muxTestConn{closed: make(chan struct{})}
	d.access.Lock()
	d.conns = append(d.conns, conn)
	d.access.Unlock()
	return conn, nil
}

func (d *muxTestDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, io.ErrClosedPipe
}

func (d *muxTestDialer) closeAll() {
	d.access.Lock()
	defer d.access.Unlock()
	for _, conn := range d.conns {
		conn.Close()
	}
}

type muxTestConn struct {
	closed chan struct{}
	once   sync.Once
}

func (c *muxTestConn) Read(p []byte) (int, error) {
	<-c.closed
	return 0, io.EOF
}

func (c *muxTestConn) Write(p []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, io.ErrClosedPipe
	default:
		return len(p), nil
	}
}

func (c *muxTestConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
	})
	return nil
}

func (c *muxTestConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
}

func (c *muxTestConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 2}
}

func (c *muxTestConn) SetDeadline(t time.Time) error {
	return nil
}

func (c *muxTestConn) SetReadDeadline(t time.Time) error {
	return nil
}

func (c *muxTestConn) SetWriteDeadline(t time.Time) error {
	return nil
}

func TestMultiplexStreamLimitsWithoutMaxConnections(t *testing.T) {
	tests := []struct {
		name    string
		options option.OutboundMultiplexOptions
		streams int
		dials   int32
	}{
		{
			name:    "default",
			options: option.OutboundMultiplexOptions{Enabled: true, Protocol: "smux"},
			streams: 2,
			dials:   1,
		},
		{
			name:    "default-eight-streams",
			options: option.OutboundMultiplexOptions{Enabled: true, Protocol: "smux"},
			streams: 9,
			dials:   2,
		},
		{
			name:    "min-streams",
			options: option.OutboundMultiplexOptions{Enabled: true, Protocol: "smux", MinStreams: 4},
			streams: 2,
			dials:   1,
		},
		{
			name:    "min-streams-one",
			options: option.OutboundMultiplexOptions{Enabled: true, Protocol: "smux", MinStreams: 1},
			streams: 2,
			dials:   2,
		},
		{
			name:    "max-streams-one",
			options: option.OutboundMultiplexOptions{Enabled: true, Protocol: "smux", MaxStreams: 1},
			streams: 2,
			dials:   2,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			dialer := &muxTestDialer{}
			t.Cleanup(dialer.closeAll)
			client, err := NewClientWithOptions(dialer, logger.NOP(), testCase.options)
			if err != nil {
				t.Fatal(err)
			}
			streams := make([]net.Conn, 0, testCase.streams)
			for i := 0; i < testCase.streams; i++ {
				conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:443"))
				if err != nil {
					for _, stream := range streams {
						stream.Close()
					}
					t.Fatalf("dial stream %d: %v", i, err)
				}
				streams = append(streams, conn)
			}
			if got := dialer.dials.Load(); got != testCase.dials {
				t.Fatalf("expected %d connection dials, got %d", testCase.dials, got)
			}
			for _, stream := range streams {
				stream.Close()
			}
		})
	}
}

func TestMultiplexMaxConnectionsReusesSessions(t *testing.T) {
	dialer := &muxTestDialer{}
	t.Cleanup(dialer.closeAll)
	client, err := NewClientWithOptions(dialer, logger.NOP(), option.OutboundMultiplexOptions{
		Enabled:        true,
		Protocol:       "smux",
		MaxConnections: 2,
		MinStreams:     1,
	})
	if err != nil {
		t.Fatal(err)
	}
	streams := make([]net.Conn, 0, 3)
	defer func() {
		for _, stream := range streams {
			stream.Close()
		}
	}()
	for i := 0; i < 3; i++ {
		conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:443"))
		if err != nil {
			t.Fatalf("dial stream %d: %v", i, err)
		}
		streams = append(streams, conn)
	}
	if got := dialer.dials.Load(); got != 2 {
		t.Fatalf("expected 2 connection dials, got %d", got)
	}
}
