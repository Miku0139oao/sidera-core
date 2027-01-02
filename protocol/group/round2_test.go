package group

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/dialer"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	C "github.com/Miku0139oao/sidera-core/constant"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type networkStrategyOutbound struct {
	*stubGroupOutbound
	dialType      []C.InterfaceType
	listenType    []C.InterfaceType
	listenAddress netip.Addr
}

func (o *networkStrategyOutbound) DialParallelNetwork(_ context.Context, _ string, _ M.Socksaddr, _ []netip.Addr, _ *C.NetworkStrategy, interfaceType []C.InterfaceType, _ []C.InterfaceType, _ time.Duration) (net.Conn, error) {
	o.dialType = interfaceType
	return o.conn, nil
}

func (o *networkStrategyOutbound) ListenSerialNetworkPacket(_ context.Context, _ M.Socksaddr, _ []netip.Addr, _ *C.NetworkStrategy, interfaceType []C.InterfaceType, _ []C.InterfaceType, _ time.Duration) (net.PacketConn, netip.Addr, error) {
	o.listenType = interfaceType
	return o.packetConn, o.listenAddress, nil
}

func (o *networkStrategyOutbound) ListenPacketWithDestination(context.Context, M.Socksaddr) (net.PacketConn, netip.Addr, error) {
	return o.packetConn, o.listenAddress, nil
}

func TestGroupsForwardNetworkStrategy(t *testing.T) {
	for _, groupType := range []string{C.TypeSelector, C.TypeURLTest} {
		t.Run(groupType, func(t *testing.T) {
			conn := &recordingGroupConn{}
			packetConn := &recordingGroupPacketConn{}
			address := netip.MustParseAddr("192.0.2.1")
			member := &networkStrategyOutbound{
				stubGroupOutbound: newStubGroupOutbound("member", conn, packetConn),
				listenAddress:     address,
			}
			var (
				group          N.Dialer
				interruptGroup *interrupt.Group
			)
			if groupType == C.TypeSelector {
				selector := &Selector{
					Adapter:        outbound.NewAdapter(C.TypeSelector, "group", nil, nil),
					interruptGroup: interrupt.NewGroup(),
				}
				selector.selected.Store(member)
				group, interruptGroup = selector, selector.interruptGroup
			} else {
				urlTest := newURLTestForHistoryTest(urltest.NewHistoryStorage(), []adapter.Outbound{member}, member)
				group, interruptGroup = urlTest, urlTest.group.interruptGroup
			}
			strategy := C.NetworkStrategyDefault
			interfaceType := []C.InterfaceType{C.InterfaceTypeCellular}
			destination := M.Socksaddr{Fqdn: "example.com", Port: 443}

			_, err := dialer.DialSerialNetwork(context.Background(), group, N.NetworkTCP, destination, []netip.Addr{address}, &strategy, interfaceType, nil, 0)
			require.NoError(t, err)
			require.Equal(t, interfaceType, member.dialType)

			_, destinationAddress, err := dialer.ListenSerialNetworkPacket(context.Background(), group, destination, []netip.Addr{address}, &strategy, interfaceType, nil, 0)
			require.NoError(t, err)
			require.Equal(t, interfaceType, member.listenType)
			require.Equal(t, address, destinationAddress)

			packetDialer, withDestination := group.(dialer.PacketDialerWithDestination)
			require.True(t, withDestination)
			_, destinationAddress, err = packetDialer.ListenPacketWithDestination(context.Background(), destination)
			require.NoError(t, err)
			require.Equal(t, address, destinationAddress)

			interruptGroup.Interrupt(true)
			require.Equal(t, int32(1), conn.closeCount.Load(), "connection must be tracked by the group")
			require.Equal(t, int32(2), packetConn.closeCount.Load(), "packet connections must be tracked by the group")
		})
	}
}

func TestURLTestSelectKeepsZeroDelayMember(t *testing.T) {
	history := urltest.NewHistoryStorage()
	fast := newStubGroupOutbound("fast", nil, nil)
	slow := newStubGroupOutbound("slow", nil, nil)
	history.StoreURLTestHistory("fast", &adapter.URLTestHistory{Time: time.Now(), Delay: 0})
	history.StoreURLTestHistory("slow", &adapter.URLTestHistory{Time: time.Now(), Delay: 200})
	for _, selected := range []adapter.Outbound{nil, fast, slow} {
		urlTest := newURLTestForHistoryTest(history, []adapter.Outbound{fast, slow}, selected)
		urlTest.group.tolerance = 50
		member, loaded := urlTest.group.Select(N.NetworkTCP)
		require.True(t, loaded)
		require.Equal(t, "fast", member.Tag())
	}
}

// unreachableDestinationOutbound reaches everything but example.com.
type unreachableDestinationOutbound struct {
	outbound.Adapter
}

func (o *unreachableDestinationOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if destination.Fqdn == "example.com" {
		return nil, E.New("connection refused")
	}
	return new(net.Dialer).DialContext(ctx, network, destination.String())
}

func (o *unreachableDestinationOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, E.New("unused")
}

func TestURLTestUnreachableDestinationKeepsMember(t *testing.T) {
	var tests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		tests.Add(1)
		writer.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	history := urltest.NewHistoryStorage()
	healthy := &unreachableDestinationOutbound{outbound.NewAdapter("stub", "healthy", []string{N.NetworkTCP, N.NetworkUDP}, nil)}
	other := newStubGroupOutbound("other", nil, nil)
	urlTest := newURLTestForHistoryTest(history, []adapter.Outbound{healthy, other}, healthy)
	urlTest.group.link = server.URL
	history.StoreURLTestHistory("healthy", &adapter.URLTestHistory{Time: time.Now(), Delay: 1})
	history.StoreURLTestHistory("other", &adapter.URLTestHistory{Time: time.Now(), Delay: 60000})
	existing := &recordingGroupConn{}
	urlTest.group.interruptGroup.NewConn(existing, false)

	for range 10 {
		_, err := urlTest.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{Fqdn: "example.com", Port: 443})
		require.Error(t, err)
	}
	urlTest.group.workerGroup.Wait()
	require.Equal(t, "healthy", urlTest.group.selected(N.NetworkTCP).Tag())
	require.NotNil(t, history.LoadURLTestHistory("healthy"))
	require.Zero(t, existing.closeCount.Load(), "connections of a healthy member must survive")
	require.Equal(t, int32(1), tests.Load(), "failing dials must share one test")
}
