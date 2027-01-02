package adapter

import (
	"context"
	"net"

	N "github.com/sagernet/sing/common/network"
)

type V2RayServerTransport interface {
	Network() []string
	Serve(listener net.Listener) error
	ServePacket(listener net.PacketConn) error
	Close() error
}

type V2RayServerTransportHandler interface {
	N.TCPConnectionHandlerEx
}

type V2RayClientTransport interface {
	DialContext(ctx context.Context) (net.Conn, error)
	Close() error
}

// ResetV2RayClientTransport drops the connections of a transport which will be
// used again. Transports that cannot be used after Close implement Reset.
func ResetV2RayClientTransport(transport V2RayClientTransport) {
	if resettable, isResettable := transport.(interface{ Reset() }); isResettable {
		resettable.Reset()
		return
	}
	_ = transport.Close()
}
