//go:build with_gvisor

package tailscale

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/endpoint"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/canceler"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/tailscale/net/tsaddr"
)

type capturingPacketRouter struct {
	adapter.Router
	ctx      context.Context
	conn     N.PacketConn
	metadata adapter.InboundContext
}

func (r *capturingPacketRouter) RoutePacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, _ N.CloseHandlerFunc) {
	r.ctx = ctx
	r.conn = conn
	r.metadata = metadata
}

type idleTimeoutPacketConn struct {
	closed bool
}

func (c *idleTimeoutPacketConn) ReadPacket(_ *buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, os.ErrDeadlineExceeded
}

func (c *idleTimeoutPacketConn) WritePacket(_ *buf.Buffer, _ M.Socksaddr) error {
	return nil
}

func (c *idleTimeoutPacketConn) Close() error {
	c.closed = true
	return nil
}

func (c *idleTimeoutPacketConn) LocalAddr() net.Addr {
	return &net.UDPAddr{}
}

func (c *idleTimeoutPacketConn) SetDeadline(_ time.Time) error {
	return nil
}

func (c *idleTimeoutPacketConn) SetReadDeadline(_ time.Time) error {
	return nil
}

func (c *idleTimeoutPacketConn) SetWriteDeadline(_ time.Time) error {
	return nil
}

func TestNewPacketConnectionExIdleTimeout(t *testing.T) {
	const udpTimeout = 50 * time.Millisecond
	via, err := tsaddr.MapVia(1, netip.MustParsePrefix("10.1.2.3/32"))
	if err != nil {
		t.Fatal(err)
	}
	router := &capturingPacketRouter{}
	ep := &Endpoint{
		Adapter:    endpoint.NewAdapter(C.TypeTailscale, "ts-test", []string{N.NetworkTCP, N.NetworkUDP, N.NetworkICMP}, nil),
		router:     router,
		logger:     log.NewNOPFactory().Logger(),
		udpTimeout: udpTimeout,
	}
	conn := &idleTimeoutPacketConn{}
	source := M.SocksaddrFrom(netip.MustParseAddr("100.64.0.1"), 1234)
	destination := M.SocksaddrFrom(via.Addr(), 5353)
	ep.NewPacketConnectionEx(context.Background(), conn, source, destination, nil)
	timeoutConn, ok := router.conn.(canceler.PacketConn)
	if !ok {
		t.Fatalf("expected canceler.PacketConn, got %T", router.conn)
	}
	if timeoutConn.Timeout() != udpTimeout {
		t.Fatalf("expected timeout %v, got %v", udpTimeout, timeoutConn.Timeout())
	}
	// An idle read that hits the deadline cancels the routed context.
	buffer := buf.New()
	defer buffer.Release()
	_, err = timeoutConn.ReadPacket(buffer)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected read deadline error, got %v", err)
	}
	if cause := context.Cause(router.ctx); !errors.Is(cause, os.ErrDeadlineExceeded) {
		t.Fatalf("expected canceled context with deadline cause, got %v", cause)
	}
	if err = timeoutConn.Close(); err != nil {
		t.Fatal(err)
	}
	if !conn.closed {
		t.Fatal("expected underlying packet connection to be closed")
	}
}
