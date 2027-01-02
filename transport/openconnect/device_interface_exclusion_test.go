//go:build with_gvisor

package openconnect

import (
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/control"
)

type countingInterfaceFinder struct {
	*control.DefaultInterfaceFinder
	reads atomic.Int32
}

func (f *countingInterfaceFinder) Interfaces() []control.Interface {
	f.reads.Add(1)
	return f.DefaultInterfaceFinder.Interfaces()
}

type stubTunHandler struct {
	tun.Handler
}

// The interface name is only known once the TUN is open, so opening it has to
// refresh the egress interfaces of the UDP NAT.
func TestSystemStackDeviceExcludesOpenedInterface(t *testing.T) {
	finder := &countingInterfaceFinder{DefaultInterfaceFinder: control.NewDefaultInterfaceFinder()}
	device, err := newSystemStackDevice(DeviceOptions{
		Context:         t.Context(),
		Logger:          log.NewNOPFactory().Logger(),
		Handler:         stubTunHandler{},
		UDPNATMax:       64,
		UDPTimeout:      time.Minute,
		InterfaceFinder: finder,
		MTU:             1408,
		Configuration:   Configuration{Addresses: []netip.Prefix{netip.MustParsePrefix("10.0.0.1/24")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = device.Close() })
	if device.onInterfaceOpened == nil {
		t.Fatal("opening the interface does not update the UDP NAT exclusion")
	}
	reads := finder.reads.Load()
	device.onInterfaceOpened("tunnel0")
	if finder.reads.Load() == reads {
		t.Fatal("the exclusion is not applied to the configured finder")
	}
}
