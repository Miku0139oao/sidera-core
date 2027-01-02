package group

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/batch"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
)

func RegisterURLTest(registry *outbound.Registry) {
	outbound.Register[option.URLTestOutboundOptions](registry, C.TypeURLTest, NewURLTest)
}

var (
	_ adapter.OutboundGroup           = (*URLTest)(nil)
	_ adapter.InterfaceUpdateListener = (*URLTest)(nil)

	_ dialer.ParallelNetworkDialer       = (*URLTest)(nil)
	_ dialer.PacketDialerWithDestination = (*URLTest)(nil)
)

type URLTest struct {
	outbound.Adapter
	ctx                          context.Context
	outbound                     adapter.OutboundManager
	connection                   adapter.ConnectionManager
	logger                       log.ContextLogger
	tags                         []string
	link                         string
	interval                     time.Duration
	tolerance                    uint16
	idleTimeout                  time.Duration
	group                        *URLTestGroup
	interruptExternalConnections bool
}

func NewURLTest(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.URLTestOutboundOptions) (adapter.Outbound, error) {
	outbound := &URLTest{
		Adapter:                      outbound.NewAdapter(C.TypeURLTest, tag, []string{N.NetworkTCP, N.NetworkUDP}, options.Outbounds),
		ctx:                          ctx,
		outbound:                     service.FromContext[adapter.OutboundManager](ctx),
		connection:                   service.FromContext[adapter.ConnectionManager](ctx),
		logger:                       logger,
		tags:                         options.Outbounds,
		link:                         options.URL,
		interval:                     time.Duration(options.Interval),
		tolerance:                    options.Tolerance,
		idleTimeout:                  time.Duration(options.IdleTimeout),
		interruptExternalConnections: options.InterruptExistConnections,
	}
	if len(outbound.tags) == 0 {
		return nil, E.New("missing tags")
	}
	for i, tag := range outbound.tags {
		if slices.Contains(outbound.tags[:i], tag) {
			return nil, E.New("duplicate tag: ", tag)
		}
	}
	return outbound, nil
}

func (s *URLTest) Start() error {
	outbounds := make([]adapter.Outbound, 0, len(s.tags))
	for i, tag := range s.tags {
		detour, loaded := s.outbound.Outbound(tag)
		if !loaded {
			return E.New("outbound ", i, " not found: ", tag)
		}
		outbounds = append(outbounds, detour)
	}
	group, err := NewURLTestGroup(s.ctx, s.outbound, s.logger, outbounds, s.link, s.interval, s.tolerance, s.idleTimeout, s.interruptExternalConnections)
	if err != nil {
		return err
	}
	s.group = group
	return nil
}

func (s *URLTest) PostStart() error {
	s.group.PostStart()
	return nil
}

func (s *URLTest) Close() error {
	return common.Close(
		common.PtrOrNil(s.group),
	)
}

func (s *URLTest) Now() string {
	if s.group == nil {
		return ""
	}
	if selected := s.group.selected(N.NetworkTCP); selected != nil {
		return selected.Tag()
	}
	if selected := s.group.selected(N.NetworkUDP); selected != nil {
		return selected.Tag()
	}
	return ""
}

func (s *URLTest) All() []string {
	return s.tags
}

func (s *URLTest) URLTest(ctx context.Context) (map[string]uint16, error) {
	return s.group.URLTest(ctx)
}

func (s *URLTest) CheckOutbounds() {
	s.group.CheckOutbounds(true)
}

func (s *URLTest) InterfaceUpdated() {
	group := s.group
	if group == nil {
		return
	}
	if group.pause.IsDevicePaused() || group.pause.IsNetworkPaused() {
		return
	}
	group.startCheck(true)
}

func (s *URLTest) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return s.dial(ctx, network, func(member adapter.Outbound) (net.Conn, error) {
		return member.DialContext(ctx, network, destination)
	})
}

func (s *URLTest) DialParallelNetwork(ctx context.Context, network string, destination M.Socksaddr, destinationAddresses []netip.Addr, strategy *C.NetworkStrategy, interfaceType []C.InterfaceType, fallbackInterfaceType []C.InterfaceType, fallbackDelay time.Duration) (net.Conn, error) {
	return s.dial(ctx, network, func(member adapter.Outbound) (net.Conn, error) {
		return dialer.DialSerialNetwork(ctx, member, network, destination, destinationAddresses, strategy, interfaceType, fallbackInterfaceType, fallbackDelay)
	})
}

func (s *URLTest) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	conn, _, err := s.listen(ctx, func(member adapter.Outbound) (net.PacketConn, netip.Addr, error) {
		packetConn, listenErr := member.ListenPacket(ctx, destination)
		return packetConn, netip.Addr{}, listenErr
	})
	return conn, err
}

func (s *URLTest) ListenSerialNetworkPacket(ctx context.Context, destination M.Socksaddr, destinationAddresses []netip.Addr, strategy *C.NetworkStrategy, interfaceType []C.InterfaceType, fallbackInterfaceType []C.InterfaceType, fallbackDelay time.Duration) (net.PacketConn, netip.Addr, error) {
	return s.listen(ctx, func(member adapter.Outbound) (net.PacketConn, netip.Addr, error) {
		return dialer.ListenSerialNetworkPacket(ctx, member, destination, destinationAddresses, strategy, interfaceType, fallbackInterfaceType, fallbackDelay)
	})
}

func (s *URLTest) ListenPacketWithDestination(ctx context.Context, destination M.Socksaddr) (net.PacketConn, netip.Addr, error) {
	return s.listen(ctx, func(member adapter.Outbound) (net.PacketConn, netip.Addr, error) {
		return listenPacketWithDestination(ctx, member, destination)
	})
}

func (s *URLTest) dial(ctx context.Context, network string, dialMember func(member adapter.Outbound) (net.Conn, error)) (net.Conn, error) {
	member, err := s.member(network)
	if err != nil {
		return nil, err
	}
	conn, err := dialMember(member)
	if err != nil {
		s.memberFailed(ctx, member, err)
		return nil, err
	}
	return s.group.interruptGroup.NewConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func (s *URLTest) listen(ctx context.Context, listenMember func(member adapter.Outbound) (net.PacketConn, netip.Addr, error)) (net.PacketConn, netip.Addr, error) {
	member, err := s.member(N.NetworkUDP)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	conn, destinationAddress, err := listenMember(member)
	if err != nil {
		s.memberFailed(ctx, member, err)
		return nil, netip.Addr{}, err
	}
	return s.group.interruptGroup.NewPacketConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), destinationAddress, nil
}

func (s *URLTest) member(network string) (adapter.Outbound, error) {
	s.group.Touch()
	networkName := N.NetworkName(network)
	switch networkName {
	case N.NetworkTCP, N.NetworkUDP:
	default:
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
	member := s.group.selected(networkName)
	if member == nil {
		member, _ = s.group.Select(networkName)
	}
	if member == nil {
		return nil, E.New("missing supported outbound")
	}
	return member, nil
}

// memberFailed handles a failed dial through a member. The error alone does
// not tell a dead member from an unreachable destination, so the member is
// tested again and only the result of that test can replace it.
func (s *URLTest) memberFailed(ctx context.Context, member adapter.Outbound, err error) {
	s.logger.ErrorContext(ctx, err)
	if E.IsClosedOrCanceled(err) || errors.Is(err, adapter.ErrPacketConnectionRejected) {
		return
	}
	s.group.recheck(member)
}

func (s *URLTest) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	ctx = interrupt.ContextWithIsExternalConnection(ctx)
	s.connection.NewConnection(ctx, s, conn, metadata, onClose)
}

func (s *URLTest) NewPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	ctx = interrupt.ContextWithIsExternalConnection(ctx)
	s.connection.NewPacketConnection(ctx, s, conn, metadata, onClose)
}

// recheckInterval is the minimum time between two tests of the same member
// caused by failed dials.
const recheckInterval = 5 * time.Second

type URLTestGroup struct {
	ctx                          context.Context
	cancel                       context.CancelFunc
	outbound                     adapter.OutboundManager
	pause                        pause.Manager
	pauseCallback                *list.Element[pause.Callback]
	logger                       log.Logger
	outbounds                    []adapter.Outbound
	link                         string
	interval                     time.Duration
	tolerance                    uint16
	idleTimeout                  time.Duration
	history                      *urltest.HistoryStorage
	checking                     atomic.Bool
	selectedOutboundTCP          adapter.Outbound
	selectedOutboundUDP          adapter.Outbound
	interruptGroup               *interrupt.Group
	interruptExternalConnections bool
	access                       sync.RWMutex
	workerGroup                  sync.WaitGroup
	ticker                       *time.Ticker
	started                      bool
	closed                       bool
	closeDone                    chan struct{}
	lastActive                   common.TypedValue[time.Time]
	rechecking                   map[string]bool
	recheckedAt                  map[string]time.Time
}

func NewURLTestGroup(ctx context.Context, outboundManager adapter.OutboundManager, logger log.Logger, outbounds []adapter.Outbound, link string, interval time.Duration, tolerance uint16, idleTimeout time.Duration, interruptExternalConnections bool) (*URLTestGroup, error) {
	if interval == 0 {
		interval = C.DefaultURLTestInterval
	}
	if tolerance == 0 {
		tolerance = 50
	}
	if idleTimeout == 0 {
		idleTimeout = C.DefaultURLTestIdleTimeout
	}
	if interval > idleTimeout {
		return nil, E.New("interval must be less or equal than idle_timeout")
	}
	history := service.PtrFromContext[urltest.HistoryStorage](ctx)
	if history == nil {
		return nil, E.New("missing URL test history storage")
	}
	groupContext, cancel := context.WithCancel(ctx)
	return &URLTestGroup{
		ctx:                          groupContext,
		cancel:                       cancel,
		outbound:                     outboundManager,
		logger:                       logger,
		outbounds:                    outbounds,
		link:                         link,
		interval:                     interval,
		tolerance:                    tolerance,
		idleTimeout:                  idleTimeout,
		history:                      history,
		closeDone:                    make(chan struct{}),
		pause:                        service.FromContext[pause.Manager](ctx),
		interruptGroup:               interrupt.NewGroup(),
		interruptExternalConnections: interruptExternalConnections,
	}, nil
}

func (g *URLTestGroup) PostStart() {
	g.access.Lock()
	if g.closed || g.started {
		g.access.Unlock()
		return
	}
	g.started = true
	g.lastActive.Store(time.Now())
	g.workerGroup.Add(1)
	g.access.Unlock()
	go func() {
		defer g.workerGroup.Done()
		g.runURLTest(g.ctx, false)
	}()
}

func (g *URLTestGroup) Touch() {
	g.access.Lock()
	if !g.started || g.closed {
		g.access.Unlock()
		return
	}
	g.lastActive.Store(time.Now())
	if g.ticker != nil {
		g.access.Unlock()
		return
	}
	ticker := time.NewTicker(g.interval)
	g.ticker = ticker
	g.pauseCallback = pause.RegisterTicker(g.pause, ticker, g.interval, nil)
	g.workerGroup.Add(1)
	g.access.Unlock()
	go func() {
		defer g.workerGroup.Done()
		g.loopCheck(ticker)
	}()
}

func (g *URLTestGroup) Close() error {
	g.access.Lock()
	if g.closed {
		done := g.closeDone
		g.access.Unlock()
		<-done
		return nil
	}
	g.closed = true
	g.started = false
	g.cancel()
	ticker := g.ticker
	g.ticker = nil
	pauseCallback := g.pauseCallback
	g.pauseCallback = nil
	g.access.Unlock()

	if ticker != nil {
		ticker.Stop()
	}
	if pauseCallback != nil {
		g.pause.UnregisterCallback(pauseCallback)
	}
	g.workerGroup.Wait()
	close(g.closeDone)
	return nil
}

func (g *URLTestGroup) selected(network string) adapter.Outbound {
	g.access.RLock()
	defer g.access.RUnlock()
	if network == N.NetworkTCP {
		return g.selectedOutboundTCP
	}
	return g.selectedOutboundUDP
}

func (g *URLTestGroup) Select(network string) (adapter.Outbound, bool) {
	var minDelay uint16
	minOutbound := g.selected(network)
	if minOutbound != nil {
		if history := g.history.LoadURLTestHistory(RealTag(minOutbound)); history != nil {
			minDelay = history.Delay
		} else {
			minOutbound = nil
		}
	}
	for _, detour := range g.outbounds {
		if !common.Contains(detour.Network(), network) {
			continue
		}
		history := g.history.LoadURLTestHistory(RealTag(detour))
		if history == nil {
			continue
		}
		if minOutbound == nil || uint32(minDelay) > uint32(history.Delay)+uint32(g.tolerance) {
			minDelay = history.Delay
			minOutbound = detour
		}
	}
	if minOutbound == nil {
		for _, detour := range g.outbounds {
			if !common.Contains(detour.Network(), network) {
				continue
			}
			return detour, false
		}
		return nil, false
	}
	return minOutbound, true
}

func (g *URLTestGroup) loopCheck(ticker *time.Ticker) {
	if time.Since(g.lastActive.Load()) > g.interval {
		g.lastActive.Store(time.Now())
		g.runURLTest(g.ctx, false)
	}
	for {
		select {
		case <-g.ctx.Done():
			return
		case <-ticker.C:
		}
		if time.Since(g.lastActive.Load()) > g.idleTimeout {
			g.access.Lock()
			var pauseCallback *list.Element[pause.Callback]
			if g.ticker == ticker {
				g.ticker.Stop()
				g.ticker = nil
				pauseCallback = g.pauseCallback
				g.pauseCallback = nil
			}
			g.access.Unlock()
			if pauseCallback != nil {
				g.pause.UnregisterCallback(pauseCallback)
			}
			return
		}
		g.runURLTest(g.ctx, false)
	}
}

func (g *URLTestGroup) startCheck(force bool) {
	g.access.Lock()
	if g.closed {
		g.access.Unlock()
		return
	}
	g.workerGroup.Add(1)
	g.access.Unlock()
	go func() {
		defer g.workerGroup.Done()
		g.runURLTest(g.ctx, force)
	}()
}

func (g *URLTestGroup) beginOperation() bool {
	g.access.Lock()
	defer g.access.Unlock()
	if g.closed {
		return false
	}
	g.workerGroup.Add(1)
	return true
}

func (g *URLTestGroup) CheckOutbounds(force bool) {
	if !g.beginOperation() {
		return
	}
	defer g.workerGroup.Done()
	_, _ = g.runURLTest(g.ctx, force)
}

func (g *URLTestGroup) URLTest(ctx context.Context) (map[string]uint16, error) {
	if !g.beginOperation() {
		return nil, os.ErrClosed
	}
	defer g.workerGroup.Done()
	mergedContext, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(g.ctx, cancel)
	defer func() {
		stop()
		cancel()
	}()
	return g.runURLTest(mergedContext, false)
}

func (g *URLTestGroup) runURLTest(ctx context.Context, force bool) (map[string]uint16, error) {
	result := make(map[string]uint16)
	if g.checking.Swap(true) {
		return result, nil
	}
	defer g.checking.Store(false)
	b, _ := batch.New(ctx, batch.WithConcurrencyNum[any](10))
	checked := make(map[string]bool)
	var resultAccess sync.Mutex
	for _, detour := range g.outbounds {
		tag := detour.Tag()
		realTag := RealTag(detour)
		if checked[realTag] {
			continue
		}
		history := g.history.LoadURLTestHistory(realTag)
		if !force && history != nil && time.Since(history.Time) < g.interval {
			continue
		}
		checked[realTag] = true
		p, loaded := g.outbound.Outbound(realTag)
		if !loaded {
			continue
		}
		b.Go(realTag, func() (any, error) {
			t, available := g.testOutbound(ctx, tag, realTag, p)
			if available {
				resultAccess.Lock()
				result[tag] = t
				resultAccess.Unlock()
			}
			return nil, nil
		})
	}
	b.Wait()
	g.performUpdateCheck()
	return result, nil
}

func (g *URLTestGroup) testOutbound(ctx context.Context, tag string, realTag string, detour adapter.Outbound) (delay uint16, available bool) {
	testCtx, cancel := context.WithTimeout(ctx, C.TCPTimeout)
	defer cancel()
	delay, err := urltest.URLTest(testCtx, g.link, detour)
	if err != nil {
		if ctx.Err() != nil {
			return 0, false
		}
		g.logger.Debug("outbound ", tag, " unavailable: ", err)
		g.history.DeleteURLTestHistory(realTag)
		return 0, false
	}
	g.logger.Debug("outbound ", tag, " available: ", delay, "ms")
	g.history.StoreURLTestHistory(realTag, &adapter.URLTestHistory{
		Time:  time.Now(),
		Delay: delay,
	})
	return delay, true
}

// recheck tests a single member in the background. Repeated calls for the same
// member are merged, so a burst of failing dials costs one test.
func (g *URLTestGroup) recheck(member adapter.Outbound) {
	if g.pause != nil && (g.pause.IsDevicePaused() || g.pause.IsNetworkPaused()) {
		return
	}
	realTag := RealTag(member)
	detour, loaded := g.outbound.Outbound(realTag)
	if !loaded {
		return
	}
	g.access.Lock()
	if g.closed || g.rechecking[realTag] || time.Since(g.recheckedAt[realTag]) < recheckInterval {
		g.access.Unlock()
		return
	}
	if g.rechecking == nil {
		g.rechecking = make(map[string]bool)
		g.recheckedAt = make(map[string]time.Time)
	}
	g.rechecking[realTag] = true
	g.workerGroup.Add(1)
	g.access.Unlock()
	go func() {
		defer g.workerGroup.Done()
		g.testOutbound(g.ctx, member.Tag(), realTag, detour)
		g.access.Lock()
		delete(g.rechecking, realTag)
		g.recheckedAt[realTag] = time.Now()
		g.access.Unlock()
		g.performUpdateCheck()
	}()
}

func (g *URLTestGroup) performUpdateCheck() {
	tcpOutbound, tcpExists := g.Select(N.NetworkTCP)
	udpOutbound, udpExists := g.Select(N.NetworkUDP)
	var updated bool
	g.access.Lock()
	if g.closed {
		g.access.Unlock()
		return
	}
	if tcpOutbound != nil && (g.selectedOutboundTCP == nil || (tcpExists && tcpOutbound != g.selectedOutboundTCP)) {
		if g.selectedOutboundTCP != nil {
			updated = true
		}
		g.selectedOutboundTCP = tcpOutbound
	}
	if udpOutbound != nil && (g.selectedOutboundUDP == nil || (udpExists && udpOutbound != g.selectedOutboundUDP)) {
		if g.selectedOutboundUDP != nil {
			updated = true
		}
		g.selectedOutboundUDP = udpOutbound
	}
	g.access.Unlock()
	if updated {
		g.interruptGroup.Interrupt(g.interruptExternalConnections)
	}
}
