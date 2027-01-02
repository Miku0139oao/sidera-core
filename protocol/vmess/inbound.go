package vmess

import (
	"context"
	"net"
	"os"
	"sync"
	"time"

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
	"github.com/Miku0139oao/sidera-core/transport/v2ray"
	"github.com/sagernet/sing-vmess"
	"github.com/sagernet/sing-vmess/packetaddr"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/ntp"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.VMessInboundOptions](registry, C.TypeVMess, NewInbound)
}

var (
	_ adapter.TCPInjectableInbound = (*Inbound)(nil)
	_ adapter.ManagedUserService   = (*Inbound)(nil)
)

type Inbound struct {
	inbound.Adapter
	ctx       context.Context
	router    adapter.ConnectionRouterEx
	logger    logger.ContextLogger
	listener  *listener.Listener
	service   *vmess.Service[string]
	tlsConfig tls.ServerConfig
	transport adapter.V2RayServerTransport

	// serviceAccess guards the user tables of the service. The service itself is
	// kept across updates, as it owns the replay filter.
	serviceAccess sync.RWMutex
	serviceUsers  serviceUsers
	usersAccess   sync.RWMutex
	users         map[string]inboundUser
	managedUsers  []adapter.ManagedUser
	closeOnce     sync.Once
	done          chan struct{}
}

type serviceUsers struct {
	userList    []string
	uuidList    []string
	alterIDList []int
}

// legacyKeyUpdateInterval must be well below the two minutes for which the
// service generates legacy keys in advance.
const legacyKeyUpdateInterval = 30 * time.Second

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

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.VMessInboundOptions) (adapter.Inbound, error) {
	inbound := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeVMess, tag),
		ctx:     ctx,
		router:  uot.NewRouter(router, logger),
		logger:  logger,
		done:    make(chan struct{}),
	}
	var err error
	inbound.router, err = mux.NewRouterWithOptions(inbound.router, logger, common.PtrValueOrDefault(options.Multiplex))
	if err != nil {
		return nil, err
	}
	var serviceOptions []vmess.ServiceOption
	if timeFunc := ntp.TimeFuncFromContext(ctx); timeFunc != nil {
		serviceOptions = append(serviceOptions, vmess.ServiceWithTimeFunc(timeFunc))
	}
	if options.Transport != nil && options.Transport.Type != "" {
		serviceOptions = append(serviceOptions, vmess.ServiceWithDisableHeaderProtection())
	}
	service := vmess.NewService[string](adapter.NewUpstreamContextHandler(inbound.newConnectionEx, inbound.newPacketConnectionEx), serviceOptions...)
	inbound.service = service
	managedUsers := make([]adapter.ManagedUser, len(options.Users))
	for index, user := range options.Users {
		managedUsers[index] = adapter.ManagedUser{Name: user.Name, UUID: user.UUID, AlterID: user.AlterId}
	}
	err = inbound.UpdateManagedUsers(managedUsers)
	if err != nil {
		return nil, err
	}
	if options.TLS != nil {
		inbound.tlsConfig, err = tls.NewServer(ctx, logger, common.PtrValueOrDefault(options.TLS))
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
		AlterID:    true,
	}
}

func (h *Inbound) ManagedUsers() []adapter.ManagedUser {
	h.usersAccess.RLock()
	defer h.usersAccess.RUnlock()
	return append([]adapter.ManagedUser(nil), h.managedUsers...)
}

func (h *Inbound) UpdateManagedUsers(users []adapter.ManagedUser) error {
	userList := make([]string, len(users))
	uuidList := make([]string, len(users))
	alterIDList := make([]int, len(users))
	userMap := make(map[string]inboundUser, len(users))
	managedUsers := make([]adapter.ManagedUser, len(users))
	for index, user := range users {
		if user.UUID == "" {
			return E.New("missing uuid for user ", index)
		}
		userList[index] = user.UUID
		uuidList[index] = user.UUID
		alterIDList[index] = user.AlterID
		userMap[user.UUID] = newInboundUser(user.Name, index)
		managedUsers[index] = adapter.ManagedUser{Name: user.Name, UUID: user.UUID, AlterID: user.AlterID}
	}

	h.serviceAccess.Lock()
	defer h.serviceAccess.Unlock()
	err := h.service.UpdateUsers(userList, uuidList, alterIDList)
	if err != nil {
		return err
	}
	h.serviceUsers = serviceUsers{userList: userList, uuidList: uuidList, alterIDList: alterIDList}
	h.usersAccess.Lock()
	h.users = userMap
	h.managedUsers = managedUsers
	h.usersAccess.Unlock()
	return nil
}

// loopUpdateLegacyKeys replaces the updater of the service, which only runs if
// legacy users exist when the service starts and is not synchronized with
// connections or user updates.
func (h *Inbound) loopUpdateLegacyKeys() {
	ticker := time.NewTicker(legacyKeyUpdateInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.done:
			return
		case <-ticker.C:
			h.updateLegacyKeys()
		}
	}
}

func (h *Inbound) updateLegacyKeys() {
	h.serviceAccess.Lock()
	defer h.serviceAccess.Unlock()
	users := h.serviceUsers
	if !common.Any(users.alterIDList, func(it int) bool { return it > 0 }) {
		return
	}
	err := h.service.UpdateUsers(users.userList, users.uuidList, users.alterIDList)
	if err != nil {
		h.logger.Error(E.Cause(err, "update legacy VMess keys"))
	}
}

// userFromContext looks the user up in the current users, so that connections
// multiplexed by a user that has been removed are rejected.
func (h *Inbound) userFromContext(ctx context.Context) (inboundUser, bool) {
	userID, loaded := auth.UserFromContext[string](ctx)
	if !loaded {
		return inboundUser{}, false
	}
	h.usersAccess.RLock()
	defer h.usersAccess.RUnlock()
	user, loaded := h.users[userID]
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
	go h.loopUpdateLegacyKeys()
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
	h.closeOnce.Do(func() {
		close(h.done)
	})
	return common.Close(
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
	ctx, err := handshakelock.ContextWithReadDeadline(ctx, conn, C.TCPTimeout)
	if err != nil && !E.IsClosed(err) {
		h.logger.DebugContext(ctx, "set handshake read deadline: ", err)
	}
	handshakeConn := handshakelock.New(conn, &h.serviceAccess)
	defer handshakeConn.Release()
	err = h.service.NewConnection(handshakelock.ContextWithConn(adapter.WithContext(ctx, &metadata), handshakeConn), handshakeConn, metadata.Source, onClose)
	if err != nil {
		N.CloseOnHandshakeFailure(conn, onClose, err)
		h.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", metadata.Source))
	}
}

func (h *Inbound) newConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	handshakelock.ClearReadDeadline(ctx)
	metadata.Inbound = h.Tag()
	metadata.InboundType = h.Type()
	handshakelock.ReleaseFromContext(ctx)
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
	handshakelock.ReleaseFromContext(ctx)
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
