package openvpn

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func TestSystemDeviceDefersNamingAndDialer(t *testing.T) {
	systemDevice := newSystemDevice(DeviceOptions{})
	if systemDevice.options.MTU != DefaultMTU {
		t.Fatalf("expected default MTU %d, got %d", DefaultMTU, systemDevice.options.MTU)
	}
	if systemDevice.options.Name != "" {
		t.Fatalf("expected interface name to be calculated lazily, got %q", systemDevice.options.Name)
	}
	if systemDevice.dialer != nil {
		t.Fatal("expected interface dialer to be created on start")
	}
	_, err := systemDevice.interfaceDialer(M.ParseSocksaddr("192.0.2.1:80"))
	if err == nil || err.Error() != "system device is not ready" {
		t.Fatalf("expected not ready error, got %v", err)
	}
	_, err = systemDevice.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("192.0.2.1:80"))
	if err == nil || err.Error() != "system device is not ready" {
		t.Fatalf("expected not ready error from DialContext, got %v", err)
	}
	_, err = systemDevice.ListenPacket(context.Background(), M.ParseSocksaddr("192.0.2.1:53"))
	if err == nil || err.Error() != "system device is not ready" {
		t.Fatalf("expected not ready error from ListenPacket, got %v", err)
	}
	_, err = systemDevice.ListenPacket(context.Background(), M.ParseSocksaddr("example.com:53"))
	if err == nil || err.Error() != "invalid non-IP destination" {
		t.Fatalf("expected invalid destination error, got %v", err)
	}
}

func TestSystemDeviceUpdateConfigurationRestartsAfterFailedStart(t *testing.T) {
	systemDevice := newSystemDevice(DeviceOptions{Context: context.Background()})
	systemDevice.interfaceName = "sidera-test-ovpn"
	systemDevice.closed = true
	address := netip.MustParsePrefix("10.0.0.1/24")
	err := systemDevice.UpdateConfiguration(Configuration{Address: []netip.Prefix{address}})
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected restart attempt to hit closed device, got %v", err)
	}
}
