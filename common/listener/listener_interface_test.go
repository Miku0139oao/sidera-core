package listener

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/control"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

func TestBindInterfaceFuncInNetworkNamespace(t *testing.T) {
	// Inside a network namespace the interface index must be resolved by name
	// in the namespace itself, so the bind func must not depend on the host
	// interface finder. The listener intentionally has no NetworkManager
	// service in its context; building the func must not dereference it.
	listener := &Listener{
		ctx: context.Background(),
		listenOptions: option.ListenOptions{
			BindInterface: "dummy0",
			NetNs:         "test",
		},
	}
	bindFunc := listener.bindInterfaceFunc()
	require.NotNil(t, bindFunc)
	bindFunc, followInterface := listener.followBindInterface()
	require.NotNil(t, bindFunc)
	require.Nil(t, followInterface, "network namespace listeners keep the static bind func")
}

type stubNetworkManager struct {
	adapter.NetworkManager
	finder control.InterfaceFinder
}

func (m *stubNetworkManager) InterfaceFinder() control.InterfaceFinder {
	return m.finder
}

type trackingInterfaceFinder struct {
	*control.DefaultInterfaceFinder

	access       sync.Mutex
	registered   int
	unregistered int
}

func (f *trackingInterfaceFinder) RegisterInterfaceUpdateCallback(callback control.InterfaceUpdateCallback) *list.Element[control.InterfaceUpdateCallback] {
	f.access.Lock()
	f.registered++
	f.access.Unlock()
	return f.DefaultInterfaceFinder.RegisterInterfaceUpdateCallback(callback)
}

func (f *trackingInterfaceFinder) UnregisterInterfaceUpdateCallback(element *list.Element[control.InterfaceUpdateCallback]) {
	f.access.Lock()
	f.unregistered++
	f.access.Unlock()
	f.DefaultInterfaceFinder.UnregisterInterfaceUpdateCallback(element)
}

func (f *trackingInterfaceFinder) callbackCounts() (registered int, unregistered int) {
	f.access.Lock()
	defer f.access.Unlock()
	return f.registered, f.unregistered
}

func TestFollowBindInterfaceRegistersAndUnregistersCallback(t *testing.T) {
	finder := &trackingInterfaceFinder{DefaultInterfaceFinder: control.NewDefaultInterfaceFinder()}
	finder.UpdateInterfaces([]control.Interface{{Name: "dummy0", Index: 1}})
	ctx := service.ContextWith[adapter.NetworkManager](context.Background(), &stubNetworkManager{finder: finder})
	listener := &Listener{
		ctx:           ctx,
		logger:        logger.NOP(),
		listenOptions: option.ListenOptions{BindInterface: "dummy0"},
	}
	bindFunc, followInterface := listener.followBindInterface()
	require.NotNil(t, bindFunc)
	require.NotNil(t, followInterface)

	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, udpConn.Close()) })

	followInterface(udpConn)
	registered, unregistered := finder.callbackCounts()
	require.Equal(t, 1, registered)
	require.Zero(t, unregistered)

	// The bound interface is recreated with a new index; the callback must
	// handle the update without touching the already closed listener.
	finder.UpdateInterfaces([]control.Interface{{Name: "dummy0", Index: 2}})

	require.NoError(t, listener.Close())
	registered, unregistered = finder.callbackCounts()
	require.Equal(t, 1, registered)
	require.Equal(t, 1, unregistered)

	// Updates after Close must not reach the unregistered callback.
	finder.UpdateInterfaces([]control.Interface{{Name: "dummy0", Index: 3}})
}

func TestFollowBindInterfaceCallbackQuiescesWithClose(t *testing.T) {
	finder := &trackingInterfaceFinder{DefaultInterfaceFinder: control.NewDefaultInterfaceFinder()}
	finder.UpdateInterfaces([]control.Interface{{Name: "dummy0", Index: 1}})
	ctx := service.ContextWith[adapter.NetworkManager](context.Background(), &stubNetworkManager{finder: finder})
	for range 32 {
		listener := &Listener{
			ctx:           ctx,
			logger:        logger.NOP(),
			listenOptions: option.ListenOptions{BindInterface: "dummy0"},
		}
		_, followInterface := listener.followBindInterface()
		udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		followInterface(udpConn)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for index := range 8 {
				finder.UpdateInterfaces([]control.Interface{{Name: "dummy0", Index: index + 2}})
			}
		}()
		require.NoError(t, listener.Close())
		<-done
		require.NoError(t, udpConn.Close())
	}
}
