package tsubasa

import (
	"context"
	"net"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/inbound"
	"github.com/Miku0139oao/sidera-core/common/listener"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/Miku0139oao/sidera-core/transport/tsubasa"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.TsubasaInboundOptions](registry, C.TypeTsubasa, NewInbound)
}

type Inbound struct {
	inbound.Adapter
	ctx      context.Context
	router   adapter.ConnectionRouterEx
	logger   log.ContextLogger
	listener *listener.Listener
	options  option.TsubasaInboundOptions
	server   *tsubasa.Server
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.TsubasaInboundOptions) (adapter.Inbound, error) {
	if options.Password == "" {
		return nil, E.New("missing password")
	}
	mtu := options.MTU
	if mtu == 0 {
		mtu = defaultMTU
	}
	if mtu < 1200 || mtu > 65507 {
		return nil, E.New("mtu must be between 1200 and 65507")
	}
	obfsPrefix := options.ObfsPrefix
	switch obfsPrefix {
	case "", "none":
		obfsPrefix = "none"
	case "tls":
		if !options.Obfs {
			return nil, E.New("obfs_prefix \"tls\" requires obfs")
		}
	default:
		return nil, E.New("invalid obfs_prefix: ", obfsPrefix)
	}
	// The protocol does not discover the path MTU, so larger packets have to be
	// fragmented.
	options.UDPFragmentDefault = true
	options.MTU = mtu
	options.ObfsPrefix = obfsPrefix
	return &Inbound{
		Adapter: inbound.NewAdapter(C.TypeTsubasa, tag),
		ctx:     ctx,
		router:  router,
		logger:  logger,
		options: options,
		listener: listener.New(listener.Options{
			Context: ctx,
			Logger:  logger,
			Network: []string{N.NetworkUDP},
			Listen:  options.ListenOptions,
		}),
	}, nil
}

func (h *Inbound) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	udpConn, err := h.listener.ListenUDP()
	if err != nil {
		return err
	}
	cfg := tsubasa.ServerConfig{
		Password:    h.options.Password,
		MTU:         h.options.MTU,
		FEC:         h.options.FEC,
		Obfs:        h.options.Obfs,
		ObfsPrefix:  h.options.ObfsPrefix,
		MaxSessions: h.options.MaxSessions,
		IdleTimeout: time.Duration(h.options.IdleTimeout),
		OnStream: func(ctx context.Context, conn net.Conn, target string, source net.Addr) {
			var metadata adapter.InboundContext
			metadata.Inbound = h.Tag()
			metadata.InboundType = h.Type()
			metadata.Network = N.NetworkTCP
			metadata.Source = M.SocksaddrFromNet(source).Unwrap()
			metadata.Destination = M.ParseSocksaddr(target)
			h.logger.InfoContext(ctx, "inbound connection from ", metadata.Source, " to ", metadata.Destination)
			h.router.RouteConnectionEx(ctx, conn, metadata, nil)
		},
		OnPacket: func(ctx context.Context, conn net.PacketConn, target string, source net.Addr) {
			var metadata adapter.InboundContext
			metadata.Inbound = h.Tag()
			metadata.InboundType = h.Type()
			metadata.Network = N.NetworkUDP
			metadata.Source = M.SocksaddrFromNet(source).Unwrap()
			metadata.Destination = M.ParseSocksaddr(target)
			h.logger.InfoContext(ctx, "inbound packet connection from ", metadata.Source, " to ", metadata.Destination)
			h.router.RoutePacketConnectionEx(ctx, bufio.NewPacketConn(conn), metadata, nil)
		},
	}
	if h.options.ConnWindow > 0 {
		cfg.ConnWindow = uint64(h.options.ConnWindow)
	}
	if h.options.StreamWindow > 0 {
		cfg.StreamWindow = uint64(h.options.StreamWindow)
	}
	srv, err := tsubasa.NewServer(h.ctx, udpConn, cfg)
	if err != nil {
		_ = udpConn.Close()
		return err
	}
	h.server = srv
	srv.Start()
	return nil
}

func (h *Inbound) Close() error {
	var serverErr error
	if h.server != nil {
		serverErr = h.server.Close()
	}
	// The server already closed the socket, but not what the listener registered.
	listenerErr := h.listener.Close()
	if h.server != nil && E.IsClosed(listenerErr) {
		listenerErr = nil
	}
	return E.Errors(serverErr, listenerErr)
}
