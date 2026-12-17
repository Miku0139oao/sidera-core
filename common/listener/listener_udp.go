package listener

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strings"
	"syscall"

	"github.com/Miku0139oao/sidera-core/common/redir"
	"github.com/sagernet/sing/common/buf"
	sBufio "github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/control"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const udpOutputBatchSize = 128

func (l *Listener) ListenUDP() (net.PacketConn, error) {
	return l.ListenUDPWithConfig(net.ListenConfig{})
}

func (l *Listener) ListenUDPWithConfig(listenConfig net.ListenConfig) (net.PacketConn, error) {
	bindAddr := M.SocksaddrFrom(l.listenOptions.Listen.Build(netip.AddrFrom4([4]byte{127, 0, 0, 1})), l.listenOptions.ListenPort)
	listenConfig.Control = control.Append(listenConfig.Control, control.UDPSocketBuffer(UDPSocketBufferSize()))
	var followInterface func(conn syscall.Conn)
	if l.listenOptions.BindInterface != "" {
		var bindFunc control.Func
		bindFunc, followInterface = l.followBindInterface()
		listenConfig.Control = control.Append(listenConfig.Control, bindFunc)
	}
	if l.listenOptions.RoutingMark != 0 {
		listenConfig.Control = control.Append(listenConfig.Control, control.RoutingMark(uint32(l.listenOptions.RoutingMark)))
	}
	if l.listenOptions.ReuseAddr {
		listenConfig.Control = control.Append(listenConfig.Control, control.ReuseAddr())
	}
	var udpFragment bool
	if l.listenOptions.UDPFragment != nil {
		udpFragment = *l.listenOptions.UDPFragment
	} else {
		udpFragment = l.listenOptions.UDPFragmentDefault
	}
	if !udpFragment {
		listenConfig.Control = control.Append(listenConfig.Control, control.DisableUDPFragment())
	}
	if l.tproxy {
		listenConfig.Control = control.Append(listenConfig.Control, func(network, address string, conn syscall.RawConn) error {
			return control.Raw(conn, func(fd uintptr) error {
				return redir.TProxy(fd, !strings.HasSuffix(network, "4"), true)
			})
		})
	}
	udpConn, err := ListenNetworkNamespace[net.PacketConn](l.ctx, l.listenOptions.NetNs, func() (net.PacketConn, error) {
		return listenConfig.ListenPacket(l.ctx, M.NetworkFromNetAddr(N.NetworkUDP, bindAddr.Addr), bindAddr.String())
	})
	if err != nil {
		return nil, err
	}
	l.udpConn = udpConn.(*net.UDPConn)
	l.udpAddr = bindAddr
	if followInterface != nil {
		followInterface(l.udpConn)
	}
	l.logger.Info("udp server started at ", udpConn.LocalAddr())
	return udpConn, err
}

func (l *Listener) DialContext(dialer net.Dialer, ctx context.Context, network string, address string) (net.Conn, error) {
	return ListenNetworkNamespace[net.Conn](l.ctx, l.listenOptions.NetNs, func() (net.Conn, error) {
		if l.listenOptions.BindInterface != "" {
			dialer.Control = control.Append(dialer.Control, l.bindInterfaceFunc())
		}
		if l.listenOptions.RoutingMark != 0 {
			dialer.Control = control.Append(dialer.Control, control.RoutingMark(uint32(l.listenOptions.RoutingMark)))
		}
		if l.listenOptions.ReuseAddr {
			dialer.Control = control.Append(dialer.Control, control.ReuseAddr())
		}
		return dialer.DialContext(ctx, network, address)
	})
}

func (l *Listener) ListenPacket(listenConfig net.ListenConfig, ctx context.Context, network string, address string) (net.PacketConn, error) {
	return ListenNetworkNamespace[net.PacketConn](l.ctx, l.listenOptions.NetNs, func() (net.PacketConn, error) {
		listenConfig.Control = control.Append(listenConfig.Control, control.UDPSocketBuffer(UDPSocketBufferSize()))
		if l.listenOptions.BindInterface != "" {
			listenConfig.Control = control.Append(listenConfig.Control, l.bindInterfaceFunc())
		}
		if l.listenOptions.RoutingMark != 0 {
			listenConfig.Control = control.Append(listenConfig.Control, control.RoutingMark(uint32(l.listenOptions.RoutingMark)))
		}
		if l.listenOptions.ReuseAddr {
			listenConfig.Control = control.Append(listenConfig.Control, control.ReuseAddr())
		}
		return listenConfig.ListenPacket(ctx, network, address)
	})
}

func (l *Listener) UDPAddr() M.Socksaddr {
	return l.udpAddr
}

func (l *Listener) PacketWriter() N.PacketWriter {
	return (*packetWriter)(l)
}

func (l *Listener) loopUDPIn() {
	defer close(l.packetOutboundClosed)
	// Packet batch readers in the pinned network module do not expose recvmsg
	// flags, so they cannot distinguish a complete datagram from an MSG_TRUNC
	// prefix. Use ReadMsgUDPAddrPort here until that ownership contract includes
	// per-packet flags.
	var buffer *buf.Buffer
	if !l.threadUnsafePacketWriter {
		buffer = buf.NewPacket()
		defer buffer.Release()
		buffer.IncRef()
		defer buffer.DecRef()
	}
	if l.oobPacketHandler != nil {
		oob := make([]byte, 1024)
		for {
			if l.threadUnsafePacketWriter {
				buffer = buf.NewPacket()
			} else {
				buffer.Reset()
			}
			n, oobN, flags, addr, err := l.udpConn.ReadMsgUDPAddrPort(buffer.FreeBytes(), oob)
			if udpMessageTruncated(flags, err) {
				l.udpTruncated.Add(1)
				if l.threadUnsafePacketWriter {
					buffer.Release()
				}
				continue
			}
			if err != nil {
				if l.threadUnsafePacketWriter {
					buffer.Release()
				}
				if l.shutdown.Load() && E.IsClosed(err) {
					return
				}
				l.udpConn.Close()
				l.logger.Error("udp listener closed: ", err)
				return
			}
			buffer.Truncate(n)
			l.oobPacketHandler.NewPacket(buffer, oob[:oobN], M.SocksaddrFromNetIP(addr).Unwrap())
		}
	} else {
		for {
			if l.threadUnsafePacketWriter {
				buffer = buf.NewPacket()
			} else {
				buffer.Reset()
			}
			n, _, flags, addr, err := l.udpConn.ReadMsgUDPAddrPort(buffer.FreeBytes(), nil)
			if udpMessageTruncated(flags, err) {
				l.udpTruncated.Add(1)
				if l.threadUnsafePacketWriter {
					buffer.Release()
				}
				continue
			}
			if err != nil {
				if l.threadUnsafePacketWriter {
					buffer.Release()
				}
				if l.shutdown.Load() && E.IsClosed(err) {
					return
				}
				l.udpConn.Close()
				l.logger.Error("udp listener closed: ", err)
				return
			}
			buffer.Truncate(n)
			l.packetHandler.NewPacket(buffer, M.SocksaddrFromNetIP(addr).Unwrap())
		}
	}
}

func udpMessageTruncated(flags int, err error) bool {
	var truncFlag int
	switch runtime.GOOS {
	case "linux", "android", "solaris", "illumos":
		truncFlag = 0x20
	case "windows":
		truncFlag = 0x100
	default:
		truncFlag = 0x10
	}
	if flags&truncFlag != 0 {
		return true
	}
	// WSARecvMsg reports WSAEMSGSIZE for a truncated datagram on Windows.
	return runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(10040))
}

func (l *Listener) loopUDPOut() {
	packetConn := sBufio.NewPacketConn(l.udpConn)
	batchWriter := sBufio.NewPacketBatchWriter(packetConn)
	packets := make([]*N.PacketBuffer, 0, udpOutputBatchSize)
	buffers := make([]*buf.Buffer, 0, udpOutputBatchSize)
	destinations := make([]M.Socksaddr, 0, udpOutputBatchSize)
	for {
		select {
		case packet := <-l.packetOutbound:
			packets = append(packets, packet)
		case <-l.packetOutboundClosed:
			l.releasePacketOutbound()
			return
		}
	drain:
		for len(packets) < udpOutputBatchSize {
			select {
			case packet := <-l.packetOutbound:
				packets = append(packets, packet)
			default:
				break drain
			}
		}
		for _, packet := range packets {
			buffers = append(buffers, packet.Buffer)
			destinations = append(destinations, packet.Destination)
		}
		err := batchWriter.WritePacketBatch(buffers, destinations)
		for _, packet := range packets {
			N.PutPacketBuffer(packet)
		}
		packets = packets[:0]
		buffers = buffers[:0]
		destinations = destinations[:0]
		if l.handleUDPWriteError(err) {
			return
		}
	}
}

// isPacketTooBig reports the send error returned when a single datagram does
// not fit the route MTU or the socket send buffer. Such a packet only affects
// itself and must not tear down the shared write-back loop.
func isPacketTooBig(err error) bool {
	if runtime.GOOS == "windows" {
		return errors.Is(err, syscall.Errno(10040))
	}
	return errors.Is(err, syscall.EMSGSIZE)
}

// handleUDPWriteError reports whether the write-back loop must stop.
func (l *Listener) handleUDPWriteError(err error) bool {
	if err == nil || isPacketTooBig(err) {
		return false
	}
	if l.shutdown.Load() && E.IsClosed(err) {
		return true
	}
	l.logger.Error("udp listener write back: ", err)
	return false
}

func (l *Listener) releasePacketOutbound() {
	for {
		select {
		case packet := <-l.packetOutbound:
			packet.Buffer.Release()
			N.PutPacketBuffer(packet)
		default:
			return
		}
	}
}

type packetWriter Listener

func (w *packetWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	packet := N.NewPacketBuffer()
	packet.Buffer = buffer
	packet.Destination = destination
	select {
	case w.packetOutbound <- packet:
		return nil
	default:
		buffer.Release()
		N.PutPacketBuffer(packet)
		if w.shutdown.Load() {
			return os.ErrClosed
		}
		w.logger.Trace("dropped packet to ", destination)
		return nil
	}
}

func (w *packetWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	if len(buffers) == 0 || len(buffers) != len(destinations) {
		buf.ReleaseMulti(buffers)
		return os.ErrInvalid
	}
	for index, buffer := range buffers {
		packet := N.NewPacketBuffer()
		packet.Buffer = buffer
		packet.Destination = destinations[index]
		select {
		case w.packetOutbound <- packet:
		default:
			buffer.Release()
			N.PutPacketBuffer(packet)
			buf.ReleaseMulti(buffers[index+1:])
			if w.shutdown.Load() {
				return os.ErrClosed
			}
			w.logger.Trace("dropped packet batch to ", destinations[index])
			return nil
		}
	}
	return nil
}

func (w *packetWriter) WriteIsThreadUnsafe() {
}
