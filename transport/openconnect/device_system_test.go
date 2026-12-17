package openconnect

import (
	"context"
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
	_, err = systemDevice.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("example.com:80"))
	if err == nil || err.Error() != "invalid non-IP destination" {
		t.Fatalf("expected invalid destination error, got %v", err)
	}
}

func TestSystemDeviceUpdateConfigurationWithoutDevice(t *testing.T) {
	systemDevice := newSystemDevice(DeviceOptions{Context: context.Background()})
	systemDevice.interfaceName = "sidera-test-oc"
	address := netip.MustParsePrefix("10.0.0.1/24")
	err := systemDevice.UpdateConfiguration(Configuration{Addresses: []netip.Prefix{address}})
	if err != nil {
		t.Fatalf("expected address refresh without recovery restart, got %v", err)
	}
	if systemDevice.inet4Address != address.Addr() {
		t.Fatalf("expected inet4 address %s, got %s", address.Addr(), systemDevice.inet4Address)
	}
}
