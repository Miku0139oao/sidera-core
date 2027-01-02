package wireguard

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service/pause"
	"github.com/sagernet/wireguard-go/device"
)

type endpointTestPauseManager struct {
	devicePaused  atomic.Bool
	networkPaused atomic.Bool
}

func (m *endpointTestPauseManager) DevicePause() {
	m.devicePaused.Store(true)
}

func (m *endpointTestPauseManager) DeviceWake() {
	m.devicePaused.Store(false)
}

func (m *endpointTestPauseManager) NetworkPause() {
	m.networkPaused.Store(true)
}

func (m *endpointTestPauseManager) NetworkWake() {
	m.networkPaused.Store(false)
}

func (m *endpointTestPauseManager) IsDevicePaused() bool {
	return m.devicePaused.Load()
}

func (m *endpointTestPauseManager) IsNetworkPaused() bool {
	return m.networkPaused.Load()
}

func (m *endpointTestPauseManager) IsPaused() bool {
	return m.devicePaused.Load() || m.networkPaused.Load()
}

func (m *endpointTestPauseManager) WaitActive() {
}

func (m *endpointTestPauseManager) RegisterCallback(callback pause.Callback) *list.Element[pause.Callback] {
	return nil
}

func (m *endpointTestPauseManager) UnregisterCallback(element *list.Element[pause.Callback]) {
}

var _ pause.Manager = (*endpointTestPauseManager)(nil)

// endpointTestDevice records the calls Endpoint makes on its WireGuard device
// and counts any call that arrives after Close.
type endpointTestDevice struct {
	access    sync.Mutex
	calls     []string
	closed    bool
	lateCalls atomic.Int64
	notify    chan string
}

var _ endpointDevice = (*endpointTestDevice)(nil)

func newEndpointTestDevice() *endpointTestDevice {
	return &endpointTestDevice{}
}

func (d *endpointTestDevice) record(call string, closing bool) {
	d.access.Lock()
	if d.closed {
		d.lateCalls.Add(1)
	}
	d.calls = append(d.calls, call)
	if closing {
		d.closed = true
	}
	d.access.Unlock()
	if d.notify != nil {
		d.notify <- call
	}
}

func (d *endpointTestDevice) Up() error {
	d.record("up", false)
	return nil
}

func (d *endpointTestDevice) Down() error {
	d.record("down", false)
	return nil
}

func (d *endpointTestDevice) BindUpdate() error {
	d.record("bind-update", false)
	return nil
}

func (d *endpointTestDevice) Close() {
	d.record("close", true)
}

func (d *endpointTestDevice) InputPackets(packets []*device.InputPacketRef) []*device.InputPacketRef {
	d.record("input-packets", false)
	return packets
}

func (d *endpointTestDevice) recordedCalls() []string {
	d.access.Lock()
	defer d.access.Unlock()
	return append([]string(nil), d.calls...)
}

func newPauseDispatchWaitGroup(endpoint *Endpoint) *sync.WaitGroup {
	var dispatched sync.WaitGroup
	endpoint.pauseUpdateDispatcher = func(update func()) {
		dispatched.Go(update)
	}
	return &dispatched
}

func TestEndpointBindUpdateSkipsWhileNetworkPaused(t *testing.T) {
	manager := &endpointTestPauseManager{}
	manager.networkPaused.Store(true)
	testDevice := newEndpointTestDevice()
	endpoint := &Endpoint{
		device: testDevice,
		pause:  manager,
	}
	if err := endpoint.BindUpdate(); err != nil {
		t.Fatalf("expected BindUpdate to be skipped while the network is paused, got %v", err)
	}
	if calls := testDevice.recordedCalls(); len(calls) != 0 {
		t.Fatalf("expected device to be untouched while paused, got calls %v", calls)
	}
}

func TestEndpointBindUpdateForwardsWhenActive(t *testing.T) {
	manager := &endpointTestPauseManager{}
	testDevice := newEndpointTestDevice()
	endpoint := &Endpoint{
		device: testDevice,
		pause:  manager,
	}
	if err := endpoint.BindUpdate(); err != nil {
		t.Fatalf("unexpected BindUpdate error: %v", err)
	}
	if calls := testDevice.recordedCalls(); !slices.Equal(calls, []string{"bind-update"}) {
		t.Fatalf("expected one BindUpdate call, got %v", calls)
	}
}

func TestEndpointPauseEventsIgnoreStaleState(t *testing.T) {
	manager := &endpointTestPauseManager{}
	manager.networkPaused.Store(true)
	manager.devicePaused.Store(true)
	testDevice := newEndpointTestDevice()
	endpoint := &Endpoint{
		device: testDevice,
		pause:  manager,
	}
	endpoint.updateNetworkPause(false)
	endpoint.updateDevicePause(false)
	manager.networkPaused.Store(false)
	manager.devicePaused.Store(false)
	endpoint.updateNetworkPause(true)
	endpoint.updateDevicePause(true)
	if calls := testDevice.recordedCalls(); len(calls) != 0 {
		t.Fatalf("expected stale pause events to leave the device untouched, got calls %v", calls)
	}
}

func TestEndpointPauseCallbackDispatchesAsynchronously(t *testing.T) {
	manager := &endpointTestPauseManager{}
	manager.networkPaused.Store(true)
	testDevice := newEndpointTestDevice()
	testDevice.notify = make(chan string, 4)
	endpoint := &Endpoint{
		device: testDevice,
		pause:  manager,
	}
	endpoint.stateAccess.Lock()
	done := make(chan struct{})
	go func() {
		endpoint.onPauseUpdated(pause.EventNetworkPause)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		endpoint.stateAccess.Unlock()
		t.Fatal("pause callback blocked on state access")
	}
	select {
	case call := <-testDevice.notify:
		endpoint.stateAccess.Unlock()
		t.Fatalf("pause update touched the device before the state lock was released: %s", call)
	default:
	}
	endpoint.stateAccess.Unlock()
	select {
	case call := <-testDevice.notify:
		if call != "down" {
			t.Fatalf("expected down, got %q", call)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("dispatched pause update did not run after the state lock was released")
	}
	// The update holds stateAccess while touching the device; taking the lock
	// joins the dispatched goroutine and confirms it has finished its call.
	endpoint.stateAccess.Lock()
	calls := testDevice.recordedCalls()
	endpoint.stateAccess.Unlock()
	if !slices.Equal(calls, []string{"down"}) {
		t.Fatalf("expected one down call, got %v", calls)
	}
}

func TestEndpointPauseCallbackDispatchesToExpectedUpdate(t *testing.T) {
	tests := []struct {
		name        string
		event       int
		devicePause bool
		paused      bool
		expected    string
	}{
		{name: "device pause", event: pause.EventDevicePaused, devicePause: true, paused: true, expected: "down"},
		{name: "device wake", event: pause.EventDeviceWake, devicePause: true, paused: false, expected: "up"},
		{name: "network pause", event: pause.EventNetworkPause, devicePause: false, paused: true, expected: "down"},
		{name: "network wake", event: pause.EventNetworkWake, devicePause: false, paused: false, expected: "up"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manager := &endpointTestPauseManager{}
			if test.devicePause {
				manager.devicePaused.Store(test.paused)
			} else {
				manager.networkPaused.Store(test.paused)
			}
			testDevice := newEndpointTestDevice()
			testDevice.notify = make(chan string, 1)
			endpoint := &Endpoint{
				device: testDevice,
				pause:  manager,
			}
			endpoint.onPauseUpdated(test.event)
			select {
			case call := <-testDevice.notify:
				if call != test.expected {
					t.Fatalf("expected %q, got %q", test.expected, call)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("dispatched pause update did not touch the device")
			}
			// The update helper holds stateAccess while touching the device;
			// taking the lock joins the dispatched helper.
			endpoint.stateAccess.Lock()
			calls := testDevice.recordedCalls()
			endpoint.stateAccess.Unlock()
			if !slices.Equal(calls, []string{test.expected}) {
				t.Fatalf("expected calls [%s], got %v", test.expected, calls)
			}
		})
	}
}

func TestEndpointConcurrentCloseWithPauseAndBindUpdate(t *testing.T) {
	for range 100 {
		manager := &endpointTestPauseManager{}
		testDevice := newEndpointTestDevice()
		endpoint := &Endpoint{
			device: testDevice,
			pause:  manager,
		}
		dispatched := newPauseDispatchWaitGroup(endpoint)
		var group sync.WaitGroup
		start := make(chan struct{})
		group.Add(3)
		go func() {
			defer group.Done()
			<-start
			if err := endpoint.Close(); err != nil {
				t.Errorf("unexpected Close error: %v", err)
			}
		}()
		go func() {
			defer group.Done()
			<-start
			for range 8 {
				if err := endpoint.BindUpdate(); err != nil {
					t.Errorf("unexpected BindUpdate error: %v", err)
					return
				}
			}
		}()
		go func() {
			defer group.Done()
			<-start
			for index := range 8 {
				paused := index%2 == 0
				manager.devicePaused.Store(paused)
				manager.networkPaused.Store(paused)
				if paused {
					endpoint.onPauseUpdated(pause.EventDevicePaused)
					endpoint.onPauseUpdated(pause.EventNetworkPause)
				} else {
					endpoint.onPauseUpdated(pause.EventDeviceWake)
					endpoint.onPauseUpdated(pause.EventNetworkWake)
				}
			}
		}()
		close(start)
		group.Wait()
		if endpoint.device != nil {
			t.Fatal("expected device to be cleared after Close")
		}
		before := testDevice.recordedCalls()
		if !slices.Contains(before, "close") {
			t.Fatalf("expected device to be closed, got calls %v", before)
		}
		// Events delivered after Close must not reach the device.
		manager.devicePaused.Store(true)
		manager.networkPaused.Store(true)
		endpoint.onPauseUpdated(pause.EventDevicePaused)
		endpoint.onPauseUpdated(pause.EventNetworkPause)
		manager.devicePaused.Store(false)
		manager.networkPaused.Store(false)
		endpoint.onPauseUpdated(pause.EventDeviceWake)
		endpoint.onPauseUpdated(pause.EventNetworkWake)
		if err := endpoint.BindUpdate(); err != nil {
			t.Fatalf("unexpected BindUpdate error after Close: %v", err)
		}
		dispatched.Wait()
		after := testDevice.recordedCalls()
		if !slices.Equal(before, after) {
			t.Fatalf("expected events after Close not to touch the device, calls changed from %v to %v", before, after)
		}
		if lateCalls := testDevice.lateCalls.Load(); lateCalls != 0 {
			t.Fatalf("expected no device calls after Close, got %d", lateCalls)
		}
	}
}

func TestEndpointWakeKeepsDeviceDownWhileOtherPauseIsActive(t *testing.T) {
	manager := &endpointTestPauseManager{}
	testDevice := newEndpointTestDevice()
	endpoint := &Endpoint{device: testDevice, pause: manager}
	manager.DevicePause()
	endpoint.updateNetworkPause(false)
	manager.NetworkPause()
	manager.DeviceWake()
	endpoint.updateDevicePause(false)
	if calls := testDevice.recordedCalls(); len(calls) != 0 {
		t.Fatalf("expected the device to stay down, got calls %v", calls)
	}
	manager.NetworkWake()
	endpoint.updateNetworkPause(false)
	if calls := testDevice.recordedCalls(); !slices.Equal(calls, []string{"up"}) {
		t.Fatalf("expected one Up call, got %v", calls)
	}
}
