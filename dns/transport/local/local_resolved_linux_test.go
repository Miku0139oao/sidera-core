//go:build linux

package local

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/x/list"

	"github.com/godbus/dbus/v5"
	"github.com/stretchr/testify/require"
)

type stubResolvedInterfaceMonitor struct {
	tun.DefaultInterfaceMonitor
	registered   *list.Element[tun.DefaultInterfaceUpdateCallback]
	unregistered []*list.Element[tun.DefaultInterfaceUpdateCallback]
}

func (m *stubResolvedInterfaceMonitor) RegisterCallback(callback tun.DefaultInterfaceUpdateCallback) *list.Element[tun.DefaultInterfaceUpdateCallback] {
	m.registered = &list.Element[tun.DefaultInterfaceUpdateCallback]{Value: callback}
	return m.registered
}

func (m *stubResolvedInterfaceMonitor) UnregisterCallback(element *list.Element[tun.DefaultInterfaceUpdateCallback]) {
	m.unregistered = append(m.unregistered, element)
}

type stubResolvedSystemBus struct {
	failAt        int
	addMatchCalls atomic.Int32
	signaled      atomic.Bool
	closed        atomic.Bool
}

func (b *stubResolvedSystemBus) AddMatchSignal(_ ...dbus.MatchOption) error {
	if int(b.addMatchCalls.Add(1)) == b.failAt {
		return errors.New("add match failed")
	}
	return nil
}

func (b *stubResolvedSystemBus) Signal(_ chan<- *dbus.Signal) {
	b.signaled.Store(true)
}

func (b *stubResolvedSystemBus) Object(_ string, _ dbus.ObjectPath) dbus.BusObject {
	return nil
}

func (b *stubResolvedSystemBus) Close() error {
	b.closed.Store(true)
	return nil
}

func TestDBusResolvedResolverStartCleansUpOnFailure(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name    string
		failAt  int
		cause   string
		matches int32
	}{
		{name: "restart listener", failAt: 1, cause: "configure resolved restart listener", matches: 1},
		{name: "properties listener", failAt: 2, cause: "configure resolved properties listener", matches: 2},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			bus := &stubResolvedSystemBus{failAt: testCase.failAt}
			monitor := &stubResolvedInterfaceMonitor{}
			resolver := &DBusResolvedResolver{
				ctx:              context.Background(),
				logger:           log.NewNOPFactory().Logger(),
				interfaceMonitor: monitor,
				systemBus:        bus,
			}

			err := resolver.Start()
			require.ErrorContains(t, err, testCase.cause)
			require.EqualValues(t, testCase.matches, bus.addMatchCalls.Load())
			require.False(t, bus.signaled.Load(), "failed Start must not leave the signal channel registered")
			require.True(t, bus.closed.Load(), "failed Start must close the private D-Bus connection")
			require.NotNil(t, resolver.interfaceCallback)
			require.Len(t, monitor.unregistered, 1, "failed Start must unregister the interface callback")
			require.Same(t, resolver.interfaceCallback, monitor.unregistered[0])

			// The owner may still call Close after a failed Start.
			require.NoError(t, resolver.Close())
			require.Len(t, monitor.unregistered, 1, "Close must not unregister the callback twice")
		})
	}
}
