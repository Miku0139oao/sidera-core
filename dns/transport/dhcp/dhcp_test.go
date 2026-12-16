package dhcp

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/control"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/x/list"

	"github.com/insomniacslk/dhcp/dhcpv4"
	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type stubDHCPDialer struct{}

func (stubDHCPDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, net.ErrClosed
}

func (stubDHCPDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

type stubInterfaceFinder struct {
	control.InterfaceFinder
	interfaces   []control.Interface
	registered   []*list.Element[control.InterfaceUpdateCallback]
	unregistered []*list.Element[control.InterfaceUpdateCallback]
}

func (f *stubInterfaceFinder) ByName(name string) (*control.Interface, error) {
	for index := range f.interfaces {
		if f.interfaces[index].Name == name {
			return &f.interfaces[index], nil
		}
	}
	return nil, errors.New("interface not found: " + name)
}

func (f *stubInterfaceFinder) RegisterInterfaceUpdateCallback(callback control.InterfaceUpdateCallback) *list.Element[control.InterfaceUpdateCallback] {
	element := &list.Element[control.InterfaceUpdateCallback]{Value: callback}
	f.registered = append(f.registered, element)
	return element
}

func (f *stubInterfaceFinder) UnregisterInterfaceUpdateCallback(element *list.Element[control.InterfaceUpdateCallback]) {
	f.unregistered = append(f.unregistered, element)
}

type stubDHCPNetworkManager struct {
	adapter.NetworkManager
	interfaceMonitor tun.DefaultInterfaceMonitor
	interfaceFinder  control.InterfaceFinder
}

func (m *stubDHCPNetworkManager) InterfaceMonitor() tun.DefaultInterfaceMonitor {
	return m.interfaceMonitor
}

func (m *stubDHCPNetworkManager) InterfaceFinder() control.InterfaceFinder {
	return m.interfaceFinder
}

func (m *stubDHCPNetworkManager) DefaultNetworkInterface() *adapter.NetworkInterface {
	return nil
}

type trackingDNSTransport struct {
	adapter.DNSTransport
	closed atomic.Bool
	reset  atomic.Bool
}

func (t *trackingDNSTransport) Close() error {
	t.closed.Store(true)
	return nil
}

func (t *trackingDNSTransport) Reset() {
	t.reset.Store(true)
}

func newTestDHCPTransport(manager adapter.NetworkManager) *Transport {
	return &Transport{
		ctx:            context.Background(),
		dialer:         stubDHCPDialer{},
		logger:         log.NewNOPFactory().Logger(),
		networkManager: manager,
		ndots:          1,
		attempts:       2,
	}
}

func testDHCPQueryMessage() *mDNS.Msg {
	message := new(mDNS.Msg)
	message.SetQuestion("dhcp.example.", mDNS.TypeA)
	return message
}

func TestDHCPFailureClearsStaleServersAndSearch(t *testing.T) {
	t.Parallel()
	manager := &stubDHCPNetworkManager{interfaceFinder: &stubInterfaceFinder{}}
	transport := newTestDHCPTransport(manager)
	transport.interfaceName = "missing0"
	staleTransport := &trackingDNSTransport{}
	transport.search = []string{"old.example."}
	transport.servers = []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("198.51.100.1"), 53)}
	transport.serverTransports = []adapter.DNSTransport{staleTransport}

	err := transport.fetch()
	require.ErrorContains(t, err, "prepare interface")
	require.True(t, staleTransport.closed.Load(), "stale server transports must be closed on failure")
	require.Nil(t, transport.serverTransports)
	require.Nil(t, transport.servers)
	require.Nil(t, transport.search)
	require.Error(t, transport.lastError)
	require.False(t, transport.updatedAt.IsZero())
}

func TestDHCPExchangeRetriesAfterFailureTimeout(t *testing.T) {
	t.Parallel()
	manager := &stubDHCPNetworkManager{interfaceFinder: &stubInterfaceFinder{}}
	transport := newTestDHCPTransport(manager)
	transport.interfaceName = "missing0"
	transport.lifecycleCtx, transport.lifecycleCancel = context.WithCancel(transport.ctx)
	t.Cleanup(transport.lifecycleCancel)
	cachedFailure := errors.New("cached dhcp failure")
	transport.lastError = cachedFailure
	transport.updatedAt = time.Now()

	exchange := func() (*mDNS.Msg, error) {
		type exchangeOutcome struct {
			response *mDNS.Msg
			err      error
		}
		result := make(chan exchangeOutcome, 1)
		transport.ExchangeAsync(context.Background(), testDHCPQueryMessage(), func(response *mDNS.Msg, err error) {
			result <- exchangeOutcome{response: response, err: err}
		})
		select {
		case outcome := <-result:
			return outcome.response, outcome.err
		case <-time.After(time.Second):
			t.Fatal("ExchangeAsync callback not invoked")
			return nil, nil
		}
	}

	_, err := exchange()
	require.ErrorIs(t, err, cachedFailure)
	require.ErrorIs(t, transport.lastError, cachedFailure, "fresh failures must not trigger a refresh")

	transport.updatedAt = time.Now().Add(-C.DHCPTimeout - time.Second)
	_, err = exchange()
	require.ErrorIs(t, err, cachedFailure, "the stale failure is still returned while a refresh is kicked")
	require.Eventually(t, func() bool {
		transport.transportLock.RLock()
		defer transport.transportLock.RUnlock()
		return !errors.Is(transport.lastError, cachedFailure)
	}, time.Second, 5*time.Millisecond, "stale failure must trigger a background refresh")

	_, err = exchange()
	require.ErrorContains(t, err, "interface not found: missing0")
	require.NotErrorIs(t, err, cachedFailure)

	serverTransport := &respondingDNSTransport{}
	transport.transportLock.Lock()
	transport.lastError = nil
	transport.updatedAt = time.Now()
	transport.servers = []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.53"), 53)}
	transport.serverTransports = []adapter.DNSTransport{serverTransport}
	transport.transportLock.Unlock()
	response, err := exchange()
	require.NoError(t, err)
	require.NotNil(t, response)
	require.EqualValues(t, 1, serverTransport.responses.Load())
}

func TestDHCPRecreateServersClearsOldSearchDomains(t *testing.T) {
	t.Parallel()
	manager := &stubDHCPNetworkManager{interfaceFinder: &stubInterfaceFinder{}}
	transport := newTestDHCPTransport(manager)
	t.Cleanup(func() { transport.closeServerTransports() })
	oldTransport := &trackingDNSTransport{}
	transport.search = []string{"old.example."}
	transport.servers = []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("198.51.100.1"), 53)}
	transport.serverTransports = []adapter.DNSTransport{oldTransport}
	iface := &control.Interface{Name: "eth0"}

	packet := &dhcpv4.DHCPv4{
		Options: dhcpv4.Options{
			uint8(dhcpv4.OptionDomainNameServer): []byte{192, 0, 2, 1},
		},
	}
	err := transport.recreateServers(context.Background(), iface, packet)
	require.NoError(t, err)
	require.True(t, oldTransport.closed.Load())
	require.Empty(t, transport.search)
	require.Equal(t, []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 53)}, transport.servers)
	require.Len(t, transport.serverTransports, 1)

	packet = &dhcpv4.DHCPv4{
		Options: dhcpv4.Options{
			uint8(dhcpv4.OptionDomainNameServer): []byte{192, 0, 2, 2},
			uint8(dhcpv4.OptionDomainName):       []byte("corp.example"),
		},
	}
	err = transport.recreateServers(context.Background(), iface, packet)
	require.NoError(t, err)
	require.Equal(t, []string{"corp.example."}, transport.search)
	require.Equal(t, []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.2"), 53)}, transport.servers)
}

type respondingDNSTransport struct {
	adapter.DNSTransport
	responses atomic.Int32
}

func (t *respondingDNSTransport) ExchangeAsync(ctx context.Context, message *mDNS.Msg, callback func(response *mDNS.Msg, err error)) {
	t.responses.Add(1)
	response := new(mDNS.Msg)
	response.SetReply(message)
	callback(response, nil)
}

func TestDHCPResetPreservesValidState(t *testing.T) {
	t.Parallel()
	manager := &stubDHCPNetworkManager{interfaceFinder: &stubInterfaceFinder{}}
	transport := newTestDHCPTransport(manager)
	serverTransport := &trackingDNSTransport{}
	expectedServers := []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 53)}
	transport.updatedAt = time.Now()
	transport.servers = expectedServers
	transport.serverTransports = []adapter.DNSTransport{serverTransport}
	transport.search = []string{"corp.example."}

	transport.Reset()
	require.True(t, serverTransport.reset.Load())
	require.False(t, serverTransport.closed.Load())
	require.Equal(t, expectedServers, transport.servers)
	require.Equal(t, []string{"corp.example."}, transport.search)
	require.Equal(t, []adapter.DNSTransport{serverTransport}, transport.serverTransports)
	require.Nil(t, transport.lastError)
	require.False(t, transport.updatedAt.IsZero())
}

func TestDHCPResetWipesFailedState(t *testing.T) {
	t.Parallel()
	manager := &stubDHCPNetworkManager{interfaceFinder: &stubInterfaceFinder{}}
	transport := newTestDHCPTransport(manager)
	oldServerTransport := &trackingDNSTransport{}
	transport.lastError = errors.New("dhcp failure")
	transport.updatedAt = time.Now()
	transport.servers = []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 53)}
	transport.serverTransports = []adapter.DNSTransport{oldServerTransport}

	transport.Reset()
	require.True(t, oldServerTransport.closed.Load())
	require.Nil(t, transport.lastError)
	require.Nil(t, transport.servers)
	require.Nil(t, transport.serverTransports)
	require.True(t, transport.updatedAt.IsZero())
}

func TestDHCPFetchInterfaceChecksInterfaceUp(t *testing.T) {
	t.Parallel()
	finder := &stubInterfaceFinder{interfaces: []control.Interface{
		{Name: "eth0", Index: 1},
		{Name: "eth1", Index: 2, Flags: net.FlagUp},
	}}
	transport := newTestDHCPTransport(&stubDHCPNetworkManager{interfaceFinder: finder})

	transport.interfaceName = "eth0"
	_, err := transport.fetchInterface()
	require.ErrorContains(t, err, "interface eth0 is down")

	transport.interfaceName = "eth1"
	iface, err := transport.fetchInterface()
	require.NoError(t, err)
	require.Equal(t, "eth1", iface.Name)

	transport.interfaceName = "missing0"
	_, err = transport.fetchInterface()
	require.ErrorContains(t, err, "interface not found: missing0")
}

func TestDHCPNotifyBindInterfaceUpdate(t *testing.T) {
	t.Parallel()
	finder := &stubInterfaceFinder{}
	manager := &stubDHCPNetworkManager{interfaceFinder: finder}
	transport := newTestDHCPTransport(manager)
	transport.interfaceName = "eth0"
	transport.lifecycleCtx, transport.lifecycleCancel = context.WithCancel(transport.ctx)
	t.Cleanup(transport.lifecycleCancel)
	transport.bindInterface.Store(&control.Interface{Name: "eth0", Index: 1, Flags: net.FlagUp})

	transport.notifyBindInterfaceUpdate([]control.Interface{{Name: "eth0", Index: 1, Flags: net.FlagUp}})
	require.Nil(t, transport.lastError, "unchanged interface must not trigger a DHCP update")
	require.True(t, transport.updatedAt.IsZero())

	transport.notifyBindInterfaceUpdate([]control.Interface{{Name: "eth0", Index: 2, Flags: net.FlagUp}})
	require.ErrorContains(t, transport.lastError, "interface not found: eth0")
	require.False(t, transport.updatedAt.IsZero())
	require.Equal(t, 2, transport.bindInterface.Load().Index)

	transport.notifyBindInterfaceUpdate([]control.Interface{{Name: "eth0", Index: 2}})
	require.Nil(t, transport.bindInterface.Load())
}

func TestDHCPCloseCancelsLifecycleAndUnregistersCallbacks(t *testing.T) {
	t.Parallel()
	finder := &stubInterfaceFinder{}
	manager := &stubDHCPNetworkManager{interfaceFinder: finder}
	transport := newTestDHCPTransport(manager)
	transport.lifecycleCtx, transport.lifecycleCancel = context.WithCancel(transport.ctx)
	transport.interfaceUpdateCallback = finder.RegisterInterfaceUpdateCallback(func([]control.Interface) {})
	serverTransport := &trackingDNSTransport{}
	transport.serverTransports = []adapter.DNSTransport{serverTransport}

	require.NoError(t, transport.Close())
	require.ErrorIs(t, transport.lifecycleCtx.Err(), context.Canceled)
	require.True(t, serverTransport.closed.Load())
	require.Equal(t, []*list.Element[control.InterfaceUpdateCallback]{transport.interfaceUpdateCallback}, finder.unregistered)
}
