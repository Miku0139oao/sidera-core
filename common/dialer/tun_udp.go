package dialer

import (
	"context"
	"net"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	N "github.com/sagernet/sing/common/network"
)

// avoidDarwinTunUDPPort rebinds once if a wildcard outbound UDP socket on
// Darwin landed on the TUN flow's own source port. Keeping the first socket
// open during the retry forces the kernel to pick a different port so late
// utun replies cannot loop back into this socket after the local app closes.
// On rebind failure the original socket is kept, so an explicit udp_bind_port
// configuration does not turn into EADDRINUSE.
func avoidDarwinTunUDPPort[T interface {
	LocalAddr() net.Addr
	Close() error
}](ctx context.Context, conn T, rebind func() (T, error)) (T, error) {
	metadata := adapter.ContextFrom(ctx)
	if metadata == nil || metadata.InboundType != C.TypeTun || metadata.Network != N.NetworkUDP || metadata.Source.Port == 0 {
		return conn, nil
	}
	addr, loaded := conn.LocalAddr().(*net.UDPAddr)
	if !loaded || !addr.IP.IsUnspecified() || addr.Port != int(metadata.Source.Port) {
		return conn, nil
	}
	next, err := rebind()
	if err != nil || any(next) == nil {
		return conn, nil
	}
	_ = conn.Close()
	return next, nil
}
