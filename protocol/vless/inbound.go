package vless

import (
	"context"
	"net"
	"os"
	"sync/atomic"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/inbound"
	"github.com/Miku0139oao/sidera-core/common/handshakelock"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/common/mux"
	"github.com/Miku0139oao/sidera-core/common/tls"
	"github.com/Miku0139oao/sidera-core/common/uot"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/Miku0139oao/sidera-core/protocol/vless/xrayencryption"
	"github.com/Miku0139oao/sidera-core/transport/v2ray"
	"github.com/sagernet/sing-vmess/packetaddr"
	"github.com/sagernet/sing-vmess/vless"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.VLESSInboundOptions](registry, C.TypeVLESS, NewInbound)
}

var (
	_ adapter.TCPInjectableInbound = (*Inbound)(nil)
	_ adapter.ManagedUserService   = (*Inbound)(nil)
)

type Inbound struct {
	inbound.Adapter
	ctx        context.Context
	router     adapter.ConnectionRouterEx
	logger     logger.ContextLogger
	listener   *listener.Listener
	decryption *xrayencryption.ServerInstance
	tlsConfig  tls.ServerConfig
	transport  adapter.V2RayServerTransport
	state      atomic.Pointer[inboundState]
}

// inboundState is immutable. Updating users replaces it as a whole, so neither
// handshakes nor long-lived multiplexed connections can block an update.
type inboundState struct {
	service      *vless.Service[string]
	users        map[string]inboundUser
	managedUsers []adapter.ManagedUser
}

type inboundUser struct {
	name        string
	displayName string
}

// newInboundUser never falls back to the credential as the display name, as it
// would leak into the logs.
func newInboundUser(name string, index int) inboundUser {
	if name == "" {
		return inboundUser{displayName: F.ToString(index)}
	}
	return inboundUser{name: name, displayName: name}
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.VLESSInboundOptions) (_ adapter.Inbound, err error) {
	inbound := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeVLESS, tag),
		ctx:     ctx,
		router:  uot.NewRouter(router, logger),
		logger:  logger,
	}
	if options.Decryption != "" {
		inbound.decryption, err = xrayencryption.ParseDecryption(options.Decryption)
		if err != nil {
			return nil, E.Cause(err, "create VLESS decryption")
		}
		defer func() {
			if err != nil {
				_ = inbound.decryption.Close()
			}
		}()
	}
	inbound.router, err = mux.NewRouterWithOptions(inbound.router, logger, common.PtrValueOrDefault(options.Multiplex))
	if err != nil {
		return nil, err
	}
	managedUsers := make([]adapter.ManagedUser, len(options.Users))
	for index, user := range options.Users {
		managedUsers[index] = adapter.ManagedUser{Name: user.Name, UUID: user.UUID, Flow: user.Flow}
	}
	err = inbound.UpdateManagedUsers(managedUsers)
	if err != nil {
		return nil, err
	}
	if options.TLS != nil {
		inbound.tlsConfig, err = tls.NewServerWithOptions(tls.ServerOptions{
			Context: ctx,
			Logger:  logger,
			Options: common.PtrValueOrDefault(options.TLS),
			KTLSCompatible: common.PtrValueOrDefault(options.Transport).Type == "" &&
				!common.PtrValueOrDefault(options.Multiplex).Enabled &&
				common.All(options.Users, func(it option.VLESSUser) bool {
					return it.Flow == ""
				}),
		})
		if err != nil {
			return nil, err
		}
	}
	if options.Transport != nil {
		inbound.transport, err = v2ray.NewServerTransport(ctx, logger, common.PtrValueOrDefault(options.Transport), inbound.tlsConfig, (*inboundTransportHandler)(inbound))
		if err != nil {
			return nil, E.Cause(err, "create server transport: ", options.Transport.Type)
		}
	}
	inbound.listener = listener.New(listener.Options{
		Context:           ctx,
		Logger:            logger,
		Network:           []string{N.NetworkTCP},
		Listen:            options.ListenOptions,
		ConnectionHandler: inbound,
	})
	return inbound, nil
}

func (h *Inbound) ManagedUserSchema() adapter.ManagedUserSchema {
	return adapter.ManagedUserSchema{
		Credential: adapter.ManagedUserCredentialUUID,
		Flow:       true,
	}
}

func (h *Inbound) ManagedUsers() []adapter.ManagedUser {
	return append([]adapter.ManagedUser(nil), h.state.Load().managedUsers...)
}

func (h *Inbound) UpdateManagedUsers(users []adapter.ManagedUser) error {
	userList := make([]string, len(users))
	uuidList := make([]string, len(users))
	flowList := make([]string, len(users))
	userMap := make(map[string]inboundUser, len(users))
	managedUsers := make([]adapter.ManagedUser, len(users))
	for index, user := range users {
		if user.UUID == "" {
			return E.New("missing uuid for user ", index)
		}
		if h.decryption != nil && user.Flow == vless.FlowVision && !xrayEncryptionVisionSupported() {
			return E.New("VLESS encryption with Vision requires the badlinkname build tag")
		}
		userList[index] = user.UUID
		uuidList[index] = user.UUID
		flowList[index] = user.Flow
		userMap[user.UUID] = newInboundUser(user.Name, index)
		managedUsers[index] = adapter.ManagedUser{Name: user.Name, UUID: user.UUID, Flow: user.Flow}
	}

	service := vless.NewService[string](h.logger, adapter.NewUpstreamContextHandler(h.newConnectionEx, h.newPacketConnectionEx))
	service.UpdateUsers(userList, uuidList, flowList)
	h.state.Store(&inboundState{
		service:      service,
		users:        userMap,
		managedUsers: managedUsers,
	})
	return nil
}

// userFromContext looks the user up in the current state, so that connections
// multiplexed by a user that has been removed are rejected.
func (h *Inbound) userFromContext(ctx context.Context) (inboundUser, bool) {
	userID, loaded := auth.UserFromContext[string](ctx)
	if !loaded {
		return inboundUser{}, false
	}
	user, loaded := h.state.Load().users[userID]
	return user, loaded
}

func (h *Inbound) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if h.tlsConfig != nil {
		err := h.tlsConfig.Start()
		if err != nil {
			return err
		}
	}
	if h.transport == nil {
		return h.listener.Start()
	}
	if common.Contains(h.transport.Network(), N.NetworkTCP) {
		tcpListener, err := h.listener.ListenTCP()
		if err != nil {
			return err
		}
		go func() {
			sErr := h.transport.Serve(tcpListener)
			if sErr != nil && !E.IsClosed(sErr) {
				h.logger.Error("transport serve error: ", sErr)
			}
		}()
	}
	if common.Contains(h.transport.Network(), N.NetworkUDP) {
		udpConn, err := h.listener.ListenUDP()
		if err != nil {
			return err
		}
		go func() {
			sErr := h.transport.ServePacket(udpConn)
			if sErr != nil && !E.IsClosed(sErr) {
				h.logger.Error("transport serve error: ", sErr)
			}
		}()
	}
	return nil
}

func (h *Inbound) Close() error {
	return common.Close(
		common.PtrOrNil(h.decryption),
		h.listener,
		h.tlsConfig,
		h.transport,
	)
}

func (h *Inbound) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	if h.tlsConfig != nil && h.transport == nil {
		tlsConn, err := tls.ServerHandshake(ctx, conn, h.tlsConfig)
		if err != nil {
			N.CloseOnHandshakeFailure(conn, onClose, err)
			h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source, ": TLS handshake"))
			return
		}
		conn = tlsConn
	}
	if h.decryption != nil {
		handshakeCtx, cancelHandshake := encryptionHandshakeContext(ctx)
		decryptedConn, err := h.decryption.HandshakeContext(handshakeCtx, conn, nil)
		cancelHandshake()
		if err != nil {
			h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source, ": VLESS decryption handshake"))
			N.CloseOnHandshakeFailure(conn, onClose, err)
			return
		}
		conn = decryptedConn
	}
	ctx, err := handshakelock.ContextWithReadDeadline(ctx, conn, C.TCPTimeout)
	if err != nil && !E.IsClosed(err) {
		h.logger.DebugContext(ctx, "set handshake read deadline: ", err)
	}
	err = h.state.Load().service.NewConnection(adapter.WithContext(ctx, &metadata), conn, metadata.Source, onClose)
	if err != nil {
		N.CloseOnHandshakeFailure(conn, onClose, err)
		h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source))
	}
}

func (h *Inbound) newConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	handshakelock.ClearReadDeadline(ctx)
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	user, loaded := h.userFromContext(ctx)
	if !loaded {
		h.logger.ErrorContext(ctx, "process connection from ", metadata.Source, ": user no longer exists")
		N.CloseOnHandshakeFailure(conn, onClose, os.ErrInvalid)
		return
	}
	if user.name != "" {
		metadata.User = user.name
	}
	h.logger.InfoContext(ctx, "[", user.displayName, "] inbound connection to ", metadata.Destination)
	h.router.RouteConnectionEx(ctx, conn, metadata, onClose)
}

func (h *Inbound) newPacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	handshakelock.ClearReadDeadline(ctx)
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	user, loaded := h.userFromContext(ctx)
	if !loaded {
		h.logger.ErrorContext(ctx, "process connection from ", metadata.Source, ": user no longer exists")
		N.CloseOnHandshakeFailure(conn, onClose, os.ErrInvalid)
		return
	}
	if user.name != "" {
		metadata.User = user.name
	}
	if metadata.Destination.Fqdn == packetaddr.SeqPacketMagicAddress {
		metadata.Destination = M.Socksaddr{}
		conn = packetaddr.NewConn(bufio.NewNetPacketConn(conn), metadata.Destination)
		h.logger.InfoContext(ctx, "[", user.displayName, "] inbound packet addr connection")
	} else {
		h.logger.InfoContext(ctx, "[", user.displayName, "] inbound packet connection to ", metadata.Destination)
	}
	h.router.RoutePacketConnectionEx(ctx, conn, metadata, onClose)
}

var _ adapter.V2RayServerTransportHandler = (*inboundTransportHandler)(nil)

type inboundTransportHandler Inbound

func (h *inboundTransportHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	var metadata adapter.InboundContext
	metadata.Source = source
	metadata.Destination = destination
	//nolint:staticcheck
	metadata.InboundDetour = h.listener.ListenOptions().Detour
	//nolint:staticcheck
	h.logger.InfoContext(ctx, "inbound connection from ", metadata.Source)
	(*Inbound)(h).NewConnection(ctx, conn, metadata, onClose)
}
