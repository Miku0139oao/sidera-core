package wireguard

import (
	"reflect"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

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

func setEndpointTestDeviceUp(device *device.Device) {
	stateField := reflect.ValueOf(device).Elem().FieldByName("state")
	state := (*atomic.Uint32)(unsafe.Pointer(stateField.UnsafeAddr()))
	state.Store(1)
}

func TestEndpointBindUpdateSkipsWhileNetworkPaused(t *testing.T) {
	manager := &endpointTestPauseManager{}
	manager.networkPaused.Store(true)
	upDevice := &device.Device{}
	setEndpointTestDeviceUp(upDevice)
	endpoint := &Endpoint{
		device: upDevice,
		pause:  manager,
	}
	if err := endpoint.BindUpdate(); err != nil {
		t.Fatalf("expected BindUpdate to be skipped while the network is paused, got %v", err)
	}
}

func TestEndpointPauseEventsIgnoreStaleState(t *testing.T) {
	manager := &endpointTestPauseManager{}
	manager.networkPaused.Store(true)
	manager.devicePaused.Store(true)
	endpoint := &Endpoint{
		device: &device.Device{},
		pause:  manager,
	}
	endpoint.updateNetworkPause(false)
	endpoint.updateDevicePause(false)
}

func TestEndpointPauseCallbackDispatchesAsynchronously(t *testing.T) {
	manager := &endpointTestPauseManager{}
	endpoint := &Endpoint{pause: manager}
	endpoint.stateAccess.Lock()
	done := make(chan struct{})
	go func() {
		endpoint.onPauseUpdated(pause.EventDevicePaused)
		endpoint.onPauseUpdated(pause.EventDeviceWake)
		endpoint.onPauseUpdated(pause.EventNetworkPause)
		endpoint.onPauseUpdated(pause.EventNetworkWake)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		endpoint.stateAccess.Unlock()
		t.Fatal("pause callback blocked on state access")
	}
	endpoint.stateAccess.Unlock()
	// Let the dispatched goroutines take the state lock and return with no device.
	time.Sleep(50 * time.Millisecond)
}
