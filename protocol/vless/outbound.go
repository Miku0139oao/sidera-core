package vless

import (
	"context"
	"math/rand/v2"
	"net"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	"github.com/Miku0139oao/sidera-core/common/mux"
	"github.com/Miku0139oao/sidera-core/common/tls"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/Miku0139oao/sidera-core/protocol/vless/xrayencryption"
	"github.com/Miku0139oao/sidera-core/transport/v2ray"
	"github.com/sagernet/sing-vmess/packetaddr"
	"github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/canceler"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

func RegisterOutbound(registry *outbound.Registry) {
	outbound.Register[option.VLESSOutboundOptions](registry, C.TypeVLESS, NewOutbound)
}

var (
	_ adapter.OutboundWithMultiplex   = (*Outbound)(nil)
	_ adapter.PacketConnectionHandler = (*Outbound)(nil)
)

type Outbound struct {
	outbound.Adapter
	logger                 logger.ContextLogger
	dialer                 N.Dialer
	connection             adapter.ConnectionManager
	client                 *vless.Client
	encryption             *xrayencryption.ClientInstance
	serverAddr             M.Socksaddr
	multiplexDialer        *mux.Client
	tlsConfig              tls.Config
	tlsDialer              tls.Dialer
	transport              adapter.V2RayClientTransport
	packetAddr             bool
	xudp                   bool
	xrayPacketEncoding     bool
	xrayVisionRejectUDP443 bool
}

func NewOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.VLESSOutboundOptions) (adapter.Outbound, error) {
	outboundDialer, err := dialer.New(ctx, options.DialerOptions, options.ServerIsDomain())
	if err != nil {
		return nil, err
	}
	outbound := &Outbound{
		Adapter:    outbound.NewAdapterWithDialerOptions(C.TypeVLESS, tag, options.Network.Build(), options.DialerOptions),
		logger:     logger,
		dialer:     outboundDialer,
		connection: service.FromContext[adapter.ConnectionManager](ctx),
		serverAddr: options.ServerOptions.Build(),
	}
	if options.TLS != nil {
		outbound.tlsConfig, err = tls.NewClientWithOptions(tls.ClientOptions{
			Context:       ctx,
			Logger:        logger,
			ServerAddress: options.Server,
			Options:       common.PtrValueOrDefault(options.TLS),
			KTLSCompatible: common.PtrValueOrDefault(options.Transport).Type == "" &&
				!common.PtrValueOrDefault(options.Multiplex).Enabled &&
				options.Flow == "",
		})
		if err != nil {
			return nil, err
		}
		if outbound.tlsConfig != nil {
			outbound.tlsDialer = tls.NewDialer(outboundDialer, outbound.tlsConfig)
		}
	}
	if options.Encryption != "" {
		outbound.encryption, err = xrayencryption.ParseEncryption(options.Encryption)
		if err != nil {
			return nil, E.Cause(err, "create VLESS encryption")
		}
	}
	if outbound.encryption != nil && options.Flow == vless.FlowVision && !xrayEncryptionVisionSupported() {
		return nil, E.New("VLESS encryption with Vision requires the badlinkname build tag")
	}
	if options.Transport != nil {
		outbound.transport, err = v2ray.NewClientTransport(ctx, outbound.dialer, outbound.serverAddr, common.PtrValueOrDefault(options.Transport), outbound.tlsConfig)
		if err != nil {
			return nil, E.Cause(err, "create client transport: ", options.Transport.Type)
		}
	}
	if options.PacketEncoding == nil {
		outbound.xudp = true
	} else {
		switch *options.PacketEncoding {
		case "":
		case "packetaddr":
			outbound.packetAddr = true
		case "xudp":
			outbound.xudp = true
		default:
			return nil, E.New("unknown packet encoding: ", *options.PacketEncoding)
		}
	}
	outbound.xrayPacketEncoding = options.XrayPacketEncoding
	outbound.xrayVisionRejectUDP443 = options.XrayVisionRejectUDP443
	outbound.client, err = vless.NewClient(options.UUID, options.Flow, logger)
	if err != nil {
		return nil, err
	}
	outbound.multiplexDialer, err = mux.NewClientWithOptions((*vlessDialer)(outbound), logger, common.PtrValueOrDefault(options.Multiplex))
	if err != nil {
		return nil, err
	}
	return outbound, nil
}

func (h *Outbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if h.multiplexDialer == nil {
		switch N.NetworkName(network) {
		case N.NetworkTCP:
			h.logger.InfoContext(ctx, "outbound connection to ", destination)
		case N.NetworkUDP:
			h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
		}
		return (*vlessDialer)(h).DialContext(ctx, network, destination)
	} else {
		switch N.NetworkName(network) {
		case N.NetworkTCP:
			h.logger.InfoContext(ctx, "outbound multiplex connection to ", destination)
		case N.NetworkUDP:
			h.logger.InfoContext(ctx, "outbound multiplex packet connection to ", destination)
		}
		return h.multiplexDialer.DialContext(ctx, network, destination)
	}
}

func (h *Outbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if h.multiplexDialer == nil {
		h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
		return (*vlessDialer)(h).ListenPacket(ctx, destination)
	} else {
		h.logger.InfoContext(ctx, "outbound multiplex packet connection to ", destination)
		return h.multiplexDialer.ListenPacket(ctx, destination)
	}
}

func (h *Outbound) NewPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	if h.xrayVisionRejectUDP443 && metadata.Destination.Port == 443 {
		dropPacketConn(ctx, conn)
		N.CloseOnHandshakeFailure(conn, onClose, E.New("Xray Vision rejects UDP/443"))
		return
	}
	h.connection.NewPacketConnection(ctx, h, conn, metadata, onClose)
}

// dropPacketConn drains the inbound packet connection until it stays idle for
// 30-60 seconds, mirroring Xray's DropUDP, so the rejection error is reported
// only after the peer stops sending data instead of tearing down shared
// inbound packet connections immediately.
func dropPacketConn(ctx context.Context, conn N.PacketConn) {
	timeout := time.Duration(30+rand.IntN(60)) * time.Second
	dropCtx, dropConn := canceler.NewPacketConn(ctx, conn, timeout)
	stop := context.AfterFunc(dropCtx, func() {
		conn.SetReadDeadline(time.Now())
	})
	defer stop()
	for {
		buffer := buf.NewPacket()
		_, err := dropConn.ReadPacket(buffer)
		buffer.Release()
		if err != nil {
			break
		}
	}
}

func (h *Outbound) MultiplexEnabled() bool {
	return h.multiplexDialer != nil
}

func (h *Outbound) InterfaceUpdated() {
	if h.transport != nil {
		h.transport.Close()
	}
	if h.multiplexDialer != nil {
		h.multiplexDialer.Reset()
	}
}

func (h *Outbound) Close() error {
	return common.Close(common.PtrOrNil(h.multiplexDialer), h.transport)
}

type vlessDialer Outbound

func (h *vlessDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	networkName := N.NetworkName(network)
	if networkName != N.NetworkTCP && networkName != N.NetworkUDP {
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
	if networkName == N.NetworkUDP && h.xrayVisionRejectUDP443 && destination.Port == 443 {
		return nil, E.New("Xray Vision rejects UDP/443")
	}
	if networkName == N.NetworkUDP && h.packetAddr && !h.useXUDP(destination) && destination.IsDomain() {
		return nil, E.New("packetaddr: domain destination is not supported")
	}
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	conn, err := h.dialServer(ctx)
	if err != nil {
		return nil, err
	}
	closeOnError := func(result net.Conn, resultErr error) (net.Conn, error) {
		if resultErr != nil {
			common.Close(conn)
		}
		return result, resultErr
	}
	switch networkName {
	case N.NetworkTCP:
		h.logger.InfoContext(ctx, "outbound connection to ", destination)
		return closeOnError(h.client.DialEarlyConn(conn, destination))
	case N.NetworkUDP:
		h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
		if h.useXUDP(destination) {
			return closeOnError(h.client.DialEarlyXUDPPacketConn(conn, destination))
		} else if h.packetAddr {
			packetConn, packetErr := h.client.DialEarlyPacketConn(conn, M.Socksaddr{Fqdn: packetaddr.SeqPacketMagicAddress})
			if packetErr != nil {
				common.Close(conn)
				return nil, packetErr
			}
			return bufio.NewBindPacketConn(packetaddr.NewConn(packetConn, destination), destination), nil
		}
		return closeOnError(h.client.DialEarlyPacketConn(conn, destination))
	default:
		panic("unreachable")
	}
}

func (h *vlessDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if h.xrayVisionRejectUDP443 && destination.Port == 443 {
		return nil, E.New("Xray Vision rejects UDP/443")
	}
	h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
	if h.packetAddr && !h.useXUDP(destination) && destination.IsDomain() {
		return nil, E.New("packetaddr: domain destination is not supported")
	}
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	conn, err := h.dialServer(ctx)
	if err != nil {
		return nil, err
	}
	closeOnError := func(result net.PacketConn, resultErr error) (net.PacketConn, error) {
		if resultErr != nil {
			common.Close(conn)
		}
		return result, resultErr
	}
	if h.useXUDP(destination) {
		return closeOnError(h.client.DialEarlyXUDPPacketConn(conn, destination))
	} else if h.packetAddr {
		packetConn, packetErr := h.client.DialEarlyPacketConn(conn, M.Socksaddr{Fqdn: packetaddr.SeqPacketMagicAddress})
		if packetErr != nil {
			common.Close(conn)
			return nil, packetErr
		}
		return packetaddr.NewConn(packetConn, destination), nil
	}
	return closeOnError(h.client.DialEarlyPacketConn(conn, destination))
}

func (h *vlessDialer) dialServer(ctx context.Context) (net.Conn, error) {
	var conn net.Conn
	var err error
	if h.transport != nil {
		conn, err = h.transport.DialContext(ctx)
	} else if h.tlsDialer != nil {
		conn, err = h.tlsDialer.DialTLSContext(ctx, h.serverAddr)
	} else {
		conn, err = h.dialer.DialContext(ctx, N.NetworkTCP, h.serverAddr)
	}
	if err != nil {
		return nil, err
	}
	if h.encryption == nil {
		return conn, nil
	}
	handshakeCtx, cancelHandshake := encryptionHandshakeContext(ctx)
	encryptedConn, err := h.encryption.HandshakeContext(handshakeCtx, conn)
	cancelHandshake()
	if err != nil {
		conn.Close()
		return nil, E.Cause(err, "VLESS encryption handshake")
	}
	return encryptedConn, nil
}

func (h *vlessDialer) useXUDP(destination M.Socksaddr) bool {
	return h.xudp && (!h.xrayPacketEncoding || destination.Port != 53 && destination.Port != 443)
}
