package dhcp

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/control"
	M "github.com/sagernet/sing/common/metadata"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

type answeringTransport struct{ adapter.DNSTransport }

func (answeringTransport) ExchangeAsync(_ context.Context, message *mDNS.Msg, callback func(response *mDNS.Msg, err error)) {
	response := new(mDNS.Msg)
	response.SetReply(message)
	callback(response, nil)
}

func (answeringTransport) Close() error { return nil }

func TestDHCPRefreshDoesNotBlockQueries(t *testing.T) {
	t.Parallel()
	iface := control.Interface{Name: "eth0", Index: 1, Flags: net.FlagUp}
	transport := newTestDHCPTransport(&stubDHCPNetworkManager{interfaceFinder: &stubInterfaceFinder{interfaces: []control.Interface{iface}}})
	transport.interfaceName = iface.Name
	transport.lifecycleCtx, transport.lifecycleCancel = context.WithCancel(transport.ctx)
	t.Cleanup(transport.lifecycleCancel)
	fetching := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	transport.fetchServersHook = func(context.Context, *control.Interface) error {
		close(fetching)
		<-release
		close(finished)
		return nil
	}
	transport.servers = []M.Socksaddr{M.SocksaddrFrom(netip.MustParseAddr("192.0.2.1"), 53)}
	transport.serverTransports = []adapter.DNSTransport{answeringTransport{}}

	transport.startRefresh()
	<-fetching
	answered := make(chan error, 1)
	go func() {
		_, err := transport.Exchange(context.Background(), testDHCPQueryMessage())
		answered <- err
	}()
	select {
	case err := <-answered:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Error("a query waited for the DHCP server")
	}
	close(release)
	<-finished
}
