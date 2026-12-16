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
	cachedFailure := errors.New("cached dhcp failure")
	transport.lastError = cachedFailure
	transport.updatedAt = time.Now()

	exchange := func() error {
		result := make(chan error, 1)
		transport.ExchangeAsync(context.Background(), testDHCPQueryMessage(), func(response *mDNS.Msg, err error) {
			result <- err
		})
		select {
		case err := <-result:
			return err
		case <-time.After(time.Second):
			t.Fatal("ExchangeAsync callback not invoked")
			return nil
		}
	}

	err := exchange()
	require.ErrorIs(t, err, cachedFailure)

	transport.updatedAt = time.Now().Add(-C.DHCPTimeout - time.Second)
	err = exchange()
	require.Error(t, err)
	require.NotErrorIs(t, err, cachedFailure)
	require.ErrorContains(t, err, "prepare interface")
	require.NotErrorIs(t, transport.lastError, cachedFailure)
	require.WithinDuration(t, time.Now(), transport.updatedAt, time.Second)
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
	err := transport.recreateServers(iface, packet)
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
	err = transport.recreateServers(iface, packet)
	require.NoError(t, err)
	require.Equal(t, []string{"corp.example."}, transport.search)
	require.Equal(t, []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.2"), 53)}, transport.servers)
}
