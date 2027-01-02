package tsubasa

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/Miku0139oao/sidera-core/transport/tsubasa"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const (
	defaultPaths = 1
	defaultMTU   = 1452
	// handshakeTimeout bounds establishing one session: dialing every path and
	// the five second handshake itself.
	handshakeTimeout = 30 * time.Second
)

var _ adapter.InterfaceUpdateListener = (*Outbound)(nil)

func RegisterOutbound(registry *outbound.Registry) {
	outbound.Register[option.TsubasaOutboundOptions](registry, C.TypeTsubasa, NewOutbound)
}

type Outbound struct {
	outbound.Adapter
	ctx    context.Context
	cancel context.CancelFunc
	logger log.ContextLogger
	dialer N.Dialer
	server M.Socksaddr
	config tsubasa.Config

	access  sync.Mutex
	session *tsubasaSession
}

type tsubasaSession struct {
	done   chan struct{}
	client *tsubasa.Client
	err    error
}

func NewOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.TsubasaOutboundOptions) (adapter.Outbound, error) {
	if options.Password == "" {
		return nil, E.New("missing password")
	}
	paths := options.Paths
	if paths == 0 {
		paths = defaultPaths
	}
	if paths < 1 || paths > 16 {
		return nil, E.New("paths must be between 1 and 16")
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
	options.UDPFragmentDefault = true
	outboundDialer, err := dialer.New(ctx, options.DialerOptions, options.ServerIsDomain())
	if err != nil {
		return nil, err
	}
	lifecycleCtx, cancel := context.WithCancel(ctx)
	return &Outbound{
		Adapter: outbound.NewAdapterWithDialerOptions(C.TypeTsubasa, tag, options.Network.Build(), options.DialerOptions),
		ctx:     lifecycleCtx,
		cancel:  cancel,
		logger:  logger,
		dialer:  outboundDialer,
		server:  options.ServerOptions.Build(),
		config: tsubasa.Config{
			Password:   options.Password,
			Paths:      paths,
			MTU:        mtu,
			FEC:        options.FEC,
			Obfs:       options.Obfs,
			ObfsPrefix: obfsPrefix,
		},
	}, nil
}

// connect returns the shared session client, starting a handshake when there
// is none or the last one has ended. Concurrent requests share one handshake;
// a request whose context ends stops waiting only.
func (h *Outbound) connect(ctx context.Context) (*tsubasa.Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.access.Lock()
	if h.ctx.Err() != nil {
		h.access.Unlock()
		return nil, net.ErrClosed
	}
	s := h.session
	if s == nil || (s.client != nil && s.client.Closed()) {
		s = &tsubasaSession{done: make(chan struct{})}
		h.session = s
		go h.start(s)
	}
	h.access.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-h.ctx.Done():
		return nil, net.ErrClosed
	case <-s.done:
		if h.ctx.Err() != nil {
			return nil, net.ErrClosed
		}
		return s.client, s.err
	}
}

func (h *Outbound) start(s *tsubasaSession) {
	dialCtx, cancel := context.WithTimeout(h.ctx, handshakeTimeout)
	defer cancel()
	// A domain server is resolved once for the whole session: paths that
	// resolved to different addresses could not share the session keys.
	var resolved M.Socksaddr
	client, err := h.config.Dial(dialCtx, func(ctx context.Context) (net.Conn, error) {
		destination := h.server
		if resolved.IsValid() {
			destination = resolved
		}
		conn, err := h.dialer.DialContext(ctx, N.NetworkUDP, destination)
		if err != nil {
			return nil, err
		}
		if !resolved.IsValid() {
			if remote := M.SocksaddrFromNet(conn.RemoteAddr()).Unwrap(); remote.IsIP() && remote.Port == h.server.Port {
				resolved = remote
			}
		}
		return conn, nil
	})
	var discard *tsubasa.Client
	h.access.Lock()
	if h.session == s {
		if err != nil {
			h.session = nil
		}
	} else if err == nil {
		// The session was invalidated while handshaking: waiters must not
		// receive a client built for the old network or closed outbound.
		err, discard, client = net.ErrClosed, client, nil
	}
	s.client, s.err = client, err
	close(s.done)
	h.access.Unlock()
	if discard != nil {
		discard.Close()
	}
}

func (h *Outbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	switch N.NetworkName(network) {
	case N.NetworkTCP:
		h.logger.InfoContext(ctx, "outbound connection to ", destination)
		client, err := h.connect(ctx)
		if err != nil {
			return nil, err
		}
		return client.OpenStream(ctx, destination.String())
	case N.NetworkUDP:
		h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
		packetConn, err := h.listenPacket(ctx)
		if err != nil {
			return nil, err
		}
		return bufio.NewBindPacketConn(packetConn, destination), nil
	default:
		return nil, E.New("unsupported network: ", network)
	}
}

func (h *Outbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	ctx, metadata := adapter.ExtendContext(ctx)
	metadata.Outbound = h.Tag()
	metadata.Destination = destination
	h.logger.InfoContext(ctx, "outbound packet connection to ", destination)
	return h.listenPacket(ctx)
}

func (h *Outbound) listenPacket(ctx context.Context) (net.PacketConn, error) {
	client, err := h.connect(ctx)
	if err != nil {
		return nil, err
	}
	return client.ListenPacket()
}

// InterfaceUpdated drops the current session after the host's network
// changes; the next request establishes a new one. A handshake still in
// flight is detached and its result discarded when it completes.
func (h *Outbound) InterfaceUpdated() {
	h.access.Lock()
	s := h.session
	h.session = nil
	h.access.Unlock()
	if s == nil {
		return
	}
	select {
	case <-s.done:
		if s.client != nil {
			s.client.Close()
		}
	default:
	}
}

func (h *Outbound) Close() error {
	h.access.Lock()
	h.cancel()
	s := h.session
	h.access.Unlock()
	if s != nil {
		<-s.done
		if s.client != nil {
			s.client.Close()
		}
	}
	return nil
}
