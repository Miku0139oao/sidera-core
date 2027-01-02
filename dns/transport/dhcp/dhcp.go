package dhcp

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/dns"
	"github.com/Miku0139oao/sidera-core/dns/transport"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/control"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/task"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"

	"github.com/insomniacslk/dhcp/dhcpv4"
	mDNS "github.com/miekg/dns"
	"golang.org/x/exp/slices"
)

func RegisterTransport(registry *dns.TransportRegistry) {
	dns.RegisterTransport[option.DHCPDNSServerOptions](registry, C.DNSTypeDHCP, NewTransport)
}

var _ adapter.DNSTransport = (*Transport)(nil)

var errInterfaceIsCellular = E.New("interface is cellular")

type Transport struct {
	dns.TransportAdapter
	ctx                     context.Context
	lifecycleCtx            context.Context
	lifecycleCancel         context.CancelFunc
	dialer                  N.Dialer
	logger                  logger.ContextLogger
	networkManager          adapter.NetworkManager
	platformInterface       adapter.PlatformInterface
	interfaceName           string
	interfaceCallback       *list.Element[tun.DefaultInterfaceUpdateCallback]
	interfaceUpdateCallback *list.Element[control.InterfaceUpdateCallback]
	bindInterface           atomic.Pointer[control.Interface]
	updateAccess            sync.Mutex
	updateCancel            context.CancelFunc
	// fetchAccess serializes DHCP exchanges. It is taken before transportLock,
	// which guards the results and is never held during an exchange.
	fetchAccess             sync.Mutex
	transportLock           sync.RWMutex
	updatedAt               time.Time
	lastError               error
	servers                 []M.Socksaddr
	serverTransports        []adapter.DNSTransport
	refreshing              atomic.Bool
	search                  []string
	ndots                   int
	attempts                int
	optional                bool
	// fetchServersHook replaces the DHCP exchange in tests.
	fetchServersHook func(ctx context.Context, iface *control.Interface) error
}

func NewTransport(ctx context.Context, logger log.ContextLogger, tag string, options option.DHCPDNSServerOptions) (adapter.DNSTransport, error) {
	transportDialer, err := dns.NewLocalDialer(ctx, options.LocalDNSServerOptions)
	if err != nil {
		return nil, err
	}
	return &Transport{
		TransportAdapter:  dns.NewTransportAdapterWithLocalOptions(C.DNSTypeDHCP, tag, options.LocalDNSServerOptions),
		ctx:               ctx,
		dialer:            transportDialer,
		logger:            logger,
		networkManager:    service.FromContext[adapter.NetworkManager](ctx),
		platformInterface: service.FromContext[adapter.PlatformInterface](ctx),
		interfaceName:     options.Interface,
		ndots:             1,
		attempts:          2,
	}, nil
}

func NewRawTransport(transportAdapter dns.TransportAdapter, ctx context.Context, dialer N.Dialer, logger log.ContextLogger) *Transport {
	return &Transport{
		TransportAdapter:  transportAdapter,
		ctx:               ctx,
		dialer:            dialer,
		logger:            logger,
		networkManager:    service.FromContext[adapter.NetworkManager](ctx),
		platformInterface: service.FromContext[adapter.PlatformInterface](ctx),
		ndots:             1,
		attempts:          2,
		optional:          true,
	}
}

func (t *Transport) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if t.lifecycleCancel == nil {
		t.lifecycleCtx, t.lifecycleCancel = context.WithCancel(t.ctx)
	}
	if t.interfaceName == "" {
		interfaceMonitor := t.networkManager.InterfaceMonitor()
		if interfaceMonitor == nil {
			return E.New("missing monitor for auto DHCP, set route.auto_detect_interface")
		}
		t.interfaceCallback = interfaceMonitor.RegisterCallback(t.interfaceUpdated)
	} else {
		interfaceFinder := t.networkManager.InterfaceFinder()
		if bindInterface, err := interfaceFinder.ByName(t.interfaceName); err == nil && bindInterface.Flags&net.FlagUp != 0 {
			t.bindInterface.Store(bindInterface)
		}
		t.interfaceUpdateCallback = interfaceFinder.RegisterInterfaceUpdateCallback(func(interfaces []control.Interface) {
			t.notifyBindInterfaceUpdate(interfaces)
		})
	}
	go func() {
		err := t.fetch()
		if err != nil && t.lifecycleCtx.Err() == nil {
			if errors.Is(err, errInterfaceIsCellular) && t.optional {
				t.logger.Debug(E.Cause(errInterfaceIsCellular, "dhcp: fetch DNS servers"))
			} else {
				t.logger.Error(E.Cause(err, "dhcp: fetch DNS servers"))
			}
		}
	}()
	return nil
}

func (t *Transport) lifecycleContext() context.Context {
	return t.lifecycleCtx
}

func (t *Transport) baseContext() context.Context {
	if lifecycleCtx := t.lifecycleContext(); lifecycleCtx != nil {
		return lifecycleCtx
	}
	return t.ctx
}

func (t *Transport) Close() error {
	if t.lifecycleCancel != nil {
		t.lifecycleCancel()
	}
	t.updateAccess.Lock()
	updateCancel := t.updateCancel
	t.updateCancel = nil
	t.updateAccess.Unlock()
	if updateCancel != nil {
		updateCancel()
	}
	if t.interfaceCallback != nil {
		if interfaceMonitor := t.networkManager.InterfaceMonitor(); interfaceMonitor != nil {
			interfaceMonitor.UnregisterCallback(t.interfaceCallback)
		}
	}
	if t.interfaceUpdateCallback != nil {
		if interfaceFinder := t.networkManager.InterfaceFinder(); interfaceFinder != nil {
			interfaceFinder.UnregisterInterfaceUpdateCallback(t.interfaceUpdateCallback)
		}
	}
	t.transportLock.Lock()
	defer t.transportLock.Unlock()
	t.closeServerTransports()
	return nil
}

func (t *Transport) Reset() {
	t.transportLock.Lock()
	if t.lastError == nil && len(t.serverTransports) > 0 {
		for _, serverTransport := range t.serverTransports {
			serverTransport.Reset()
		}
		staleRefresh := time.Since(t.updatedAt) >= C.DHCPTTL
		t.transportLock.Unlock()
		if staleRefresh {
			t.startRefresh()
		}
		return
	}
	t.updatedAt = time.Time{}
	t.lastError = nil
	t.servers = nil
	t.closeServerTransports()
	t.transportLock.Unlock()
	t.startRefreshForce()
}

func (t *Transport) closeServerTransports() {
	for _, serverTransport := range t.serverTransports {
		serverTransport.Close()
	}
	t.serverTransports = nil
}

func (t *Transport) Exchange(ctx context.Context, message *mDNS.Msg) (*mDNS.Msg, error) {
	done := make(chan struct{})
	var (
		response *mDNS.Msg
		err      error
	)
	t.ExchangeAsync(ctx, message, func(callbackResponse *mDNS.Msg, callbackErr error) {
		response = callbackResponse
		err = callbackErr
		close(done)
	})
	<-done
	return response, err
}

func (t *Transport) ExchangeAsync(ctx context.Context, message *mDNS.Msg, callback func(response *mDNS.Msg, err error)) {
	t.transportLock.RLock()
	updatedAt := t.updatedAt
	lastError := t.lastError
	serverTransports := t.serverTransports
	search := t.search
	t.transportLock.RUnlock()
	if lastError != nil {
		if time.Since(updatedAt) >= C.DHCPTimeout {
			t.startRefresh()
		}
		callback(nil, E.Cause(lastError, "dhcp: fetch DNS servers"))
		return
	}
	if len(serverTransports) == 0 {
		go t.exchangeCold(ctx, message, callback)
		return
	}
	if time.Since(updatedAt) >= C.DHCPTTL {
		t.startRefresh()
	}
	t.exchangeWithTransports(ctx, message, serverTransports, search, callback)
}

func (t *Transport) exchangeCold(ctx context.Context, message *mDNS.Msg, callback func(response *mDNS.Msg, err error)) {
	err := t.fetch()
	if err != nil {
		callback(nil, E.Cause(err, "dhcp: fetch DNS servers"))
		return
	}
	t.transportLock.RLock()
	serverTransports := t.serverTransports
	search := t.search
	t.transportLock.RUnlock()
	if len(serverTransports) == 0 {
		callback(nil, E.New("dhcp: empty DNS servers from response"))
		return
	}
	t.exchangeWithTransports(ctx, message, serverTransports, search, callback)
}

func (t *Transport) Fetch() []M.Socksaddr {
	t.transportLock.RLock()
	updatedAt := t.updatedAt
	lastError := t.lastError
	servers := t.servers
	t.transportLock.RUnlock()
	if lastError != nil {
		if time.Since(updatedAt) >= C.DHCPTimeout {
			t.startRefresh()
		}
		return nil
	}
	if len(servers) > 0 && time.Since(updatedAt) >= C.DHCPTTL {
		t.startRefresh()
	}
	return servers
}

func (t *Transport) fetch() error {
	if fresh, err := t.freshResult(); fresh {
		return err
	}
	t.fetchAccess.Lock()
	defer t.fetchAccess.Unlock()
	if fresh, err := t.freshResult(); fresh {
		return err
	}
	return t.updateServers(t.baseContext())
}

func (t *Transport) freshResult() (bool, error) {
	t.transportLock.RLock()
	defer t.transportLock.RUnlock()
	if t.lastError != nil {
		return time.Since(t.updatedAt) < C.DHCPTimeout, t.lastError
	}
	return time.Since(t.updatedAt) < C.DHCPTTL, nil
}

func (t *Transport) startRefresh() {
	t.startRefresh0(false)
}

func (t *Transport) startRefreshForce() {
	t.startRefresh0(true)
}

func (t *Transport) startRefresh0(force bool) {
	lifecycleCtx := t.lifecycleContext()
	if lifecycleCtx == nil || lifecycleCtx.Err() != nil {
		return
	}
	if !t.refreshing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer t.refreshing.Store(false)
		t.fetchAccess.Lock()
		defer t.fetchAccess.Unlock()
		if lifecycleCtx.Err() != nil {
			return
		}
		if fresh, lastError := t.freshResult(); fresh && (!force || lastError == nil) {
			return
		}
		err := t.updateServers(lifecycleCtx)
		if err != nil && lifecycleCtx.Err() == nil {
			if errors.Is(err, errInterfaceIsCellular) && t.optional {
				t.logger.Debug(E.Cause(err, "dhcp: refresh DNS servers"))
			} else {
				t.logger.Error(E.Cause(err, "dhcp: refresh DNS servers"))
			}
		}
	}()
}

func (t *Transport) fetchInterface() (*control.Interface, error) {
	if t.interfaceName == "" {
		if t.networkManager.InterfaceMonitor() == nil {
			return nil, E.New("missing monitor for auto DHCP, set route.auto_detect_interface")
		}
		if t.platformInterface != nil && t.platformInterface.UsePlatformNetworkInterfaces() {
			defaultInterface := t.networkManager.DefaultNetworkInterface()
			if defaultInterface == nil {
				return nil, E.New("missing default interface")
			}
			if defaultInterface.Type == C.InterfaceTypeCellular {
				return nil, errInterfaceIsCellular
			}
			return &defaultInterface.Interface, nil
		} else {
			defaultInterface := t.networkManager.InterfaceMonitor().DefaultInterface()
			if defaultInterface == nil {
				return nil, E.New("missing default interface")
			}
			return defaultInterface, nil
		}
	} else {
		iface, err := t.networkManager.InterfaceFinder().ByName(t.interfaceName)
		if err != nil {
			return nil, err
		}
		if iface.Flags&net.FlagUp == 0 {
			return nil, E.New("interface ", t.interfaceName, " is down")
		}
		return iface, nil
	}
}

func (t *Transport) storeFailure(err error) {
	t.transportLock.Lock()
	defer t.transportLock.Unlock()
	t.closeServerTransports()
	t.servers = nil
	t.search = nil
	t.lastError = err
	t.updatedAt = time.Now()
}

func (t *Transport) updateServers(ctx context.Context) error {
	iface, err := t.fetchInterface()
	if err != nil {
		t.storeFailure(err)
		return E.Cause(err, "prepare interface")
	}
	t.logger.Info("dhcp: query DNS servers on ", iface.Name)
	fetchCtx, cancel := context.WithTimeout(ctx, C.DHCPTimeout)
	fetchServers := t.fetchServers0
	if t.fetchServersHook != nil {
		fetchServers = t.fetchServersHook
	}
	err = fetchServers(fetchCtx, iface)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		t.storeFailure(err)
		return err
	}
	t.transportLock.Lock()
	if len(t.servers) > 0 {
		t.lastError = nil
		t.updatedAt = time.Now()
		t.transportLock.Unlock()
		return nil
	}
	t.transportLock.Unlock()
	err = E.New("dhcp: empty DNS servers response")
	t.storeFailure(err)
	return err
}

func (t *Transport) notifyBindInterfaceUpdate(interfaces []control.Interface) {
	var bindInterface *control.Interface
	bindInterfaceIndex := slices.IndexFunc(interfaces, func(it control.Interface) bool {
		return it.Name == t.interfaceName && it.Flags&net.FlagUp != 0
	})
	if bindInterfaceIndex != -1 {
		bindInterface = &interfaces[bindInterfaceIndex]
	}
	t.updateAccess.Lock()
	previous := t.bindInterface.Load()
	var changed bool
	if previous == nil || bindInterface == nil {
		changed = (previous == nil) != (bindInterface == nil)
	} else {
		changed = !previous.Equals(*bindInterface)
	}
	if changed {
		t.bindInterface.Store(bindInterface)
	}
	t.updateAccess.Unlock()
	if changed {
		t.interfaceUpdated(bindInterface, 0)
	}
}

func (t *Transport) interfaceUpdated(defaultInterface *control.Interface, flags int) {
	lifecycleCtx := t.lifecycleContext()
	if lifecycleCtx == nil || lifecycleCtx.Err() != nil {
		return
	}
	updateContext, updateCancel := context.WithCancel(lifecycleCtx)
	t.updateAccess.Lock()
	previousCancel := t.updateCancel
	t.updateCancel = updateCancel
	t.updateAccess.Unlock()
	if previousCancel != nil {
		previousCancel()
	}
	go func() {
		defer updateCancel()
		t.fetchAccess.Lock()
		defer t.fetchAccess.Unlock()
		if updateContext.Err() != nil {
			return
		}
		t.transportLock.Lock()
		t.updatedAt = time.Time{}
		t.lastError = nil
		t.servers = nil
		t.search = nil
		t.closeServerTransports()
		t.transportLock.Unlock()
		err := t.updateServers(updateContext)
		if err == nil || updateContext.Err() != nil {
			return
		}
		if errors.Is(err, errInterfaceIsCellular) && t.optional {
			t.logger.Debug(E.Cause(errInterfaceIsCellular, "dhcp: update DNS servers"))
		} else {
			t.logger.Error("dhcp: update DNS servers: ", err)
		}
	}()
}

func (t *Transport) fetchServers0(ctx context.Context, iface *control.Interface) error {
	var listener net.ListenConfig
	listener.Control = control.Append(listener.Control, control.BindToInterface(t.networkManager.InterfaceFinder(), iface.Name, iface.Index))
	listener.Control = control.Append(listener.Control, control.ReuseAddr())
	listenAddr := "0.0.0.0:68"
	if runtime.GOOS == "linux" || runtime.GOOS == "android" {
		listenAddr = "255.255.255.255:68"
	}
	var (
		packetConn net.PacketConn
		err        error
	)
	for range 5 {
		packetConn, err = listener.ListenPacket(ctx, "udp4", listenAddr)
		if err == nil || !errors.Is(err, syscall.EADDRINUSE) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	if err != nil {
		return err
	}
	defer packetConn.Close()

	discovery, err := dhcpv4.NewDiscovery(iface.HardwareAddr, dhcpv4.WithBroadcast(true), dhcpv4.WithRequestedOptions(
		dhcpv4.OptionDomainName,
		dhcpv4.OptionDomainNameServer,
		dhcpv4.OptionDNSDomainSearchList,
	))
	if err != nil {
		return err
	}

	_, err = packetConn.WriteTo(discovery.ToBytes(), &net.UDPAddr{IP: net.IPv4bcast, Port: 67})
	if err != nil {
		return err
	}

	var group task.Group
	group.Append0(func(_ context.Context) error {
		return t.fetchServersResponse(ctx, iface, packetConn, discovery.TransactionID)
	})
	group.Cleanup(func() {
		packetConn.Close()
	})
	return group.Run(ctx)
}

func (t *Transport) fetchServersResponse(ctx context.Context, iface *control.Interface, packetConn net.PacketConn, transactionID dhcpv4.TransactionID) error {
	buffer := buf.NewSize(dhcpv4.MaxMessageSize)
	defer buffer.Release()

	for {
		buffer.Reset()
		_, _, err := buffer.ReadPacketFrom(packetConn)
		if err != nil {
			if errors.Is(err, io.ErrShortBuffer) {
				continue
			}
			return err
		}

		dhcpPacket, err := dhcpv4.FromBytes(buffer.Bytes())
		if err != nil {
			t.logger.Trace("dhcp: parse DHCP response: ", err)
			return err
		}

		if dhcpPacket.MessageType() != dhcpv4.MessageTypeOffer {
			t.logger.Trace("dhcp: expected OFFER response, but got ", dhcpPacket.MessageType())
			continue
		}

		if dhcpPacket.TransactionID != transactionID {
			t.logger.Trace("dhcp: expected transaction ID ", transactionID, ", but got ", dhcpPacket.TransactionID)
			continue
		}

		return t.recreateServers(ctx, iface, dhcpPacket)
	}
}

func (t *Transport) recreateServers(ctx context.Context, iface *control.Interface, dhcpPacket *dhcpv4.DHCPv4) error {
	// Close cancels the context before it takes the lock, so nothing is
	// installed after it released the servers.
	t.transportLock.Lock()
	defer t.transportLock.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	t.search = nil
	searchList := dhcpPacket.DomainSearch()
	if searchList != nil && len(searchList.Labels) > 0 {
		t.search = common.Filter(common.Map(searchList.Labels, mDNS.Fqdn), func(it string) bool {
			return it != "."
		})
	} else if dhcpPacket.DomainName() != "" {
		domainName := mDNS.Fqdn(dhcpPacket.DomainName())
		if domainName != "." {
			t.search = []string{domainName}
		}
	}
	serverAddrs := common.Map(dhcpPacket.DNS(), func(it net.IP) M.Socksaddr {
		return M.SocksaddrFrom(M.AddrFromIP(it), 53)
	})
	if len(serverAddrs) > 0 && !slices.Equal(t.servers, serverAddrs) {
		t.logger.Info("dhcp: updated DNS servers from ", iface.Name, ": [", strings.Join(common.Map(serverAddrs, M.Socksaddr.String), ","), "], search: [", strings.Join(t.search, ","), "]")
	}
	if !slices.Equal(t.servers, serverAddrs) || t.serverTransports == nil {
		t.closeServerTransports()
		serverTransports := make([]adapter.DNSTransport, 0, len(serverAddrs))
		for _, serverAddr := range serverAddrs {
			serverTransport := transport.NewUDPRaw(t.logger, dns.NewTransportAdapter(C.DNSTypeUDP, "", nil), t.dialer, serverAddr)
			err := serverTransport.Start(adapter.StartStateStart)
			if err != nil {
				for _, startedTransport := range serverTransports {
					startedTransport.Close()
				}
				return E.Cause(err, "initialize transport for ", serverAddr)
			}
			serverTransports = append(serverTransports, serverTransport)
		}
		t.serverTransports = serverTransports
	}
	t.servers = serverAddrs
	return nil
}
