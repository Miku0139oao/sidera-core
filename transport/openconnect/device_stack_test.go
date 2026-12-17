//go:build with_gvisor

package openconnect

import (
	"context"
	"net/netip"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func discardStackOutbound(packetBuffers []*buf.Buffer) error {
	buf.ReleaseMulti(packetBuffers)
	return nil
}

func newAddressChangeTestDevice(t *testing.T, ctx context.Context) *stackDevice {
	t.Helper()
	stackDevice, err := newStackDevice(DeviceOptions{
		Context: ctx,
		MTU:     1500,
		Configuration: Configuration{
			Addresses: []netip.Prefix{netip.MustParsePrefix("10.0.0.1/24")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stackDevice.SetPacketWriter(discardStackOutbound)
	return stackDevice
}

func TestStackDeviceClosesUDPConnectionsOnAddressChange(t *testing.T) {
	ctx := context.Background()
	stackDevice := newAddressChangeTestDevice(t, ctx)
	defer stackDevice.Close()
	destination := M.ParseSocksaddrHostPort("1.1.1.1", 53)
	udpConn, err := stackDevice.DialContext(ctx, N.NetworkUDP, destination)
	if err != nil {
		t.Fatal(err)
	}
	packetConn, err := stackDevice.ListenPacket(ctx, destination)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = udpConn.Write([]byte("open")); err != nil {
		t.Fatalf("expected UDP conn write to succeed: %v", err)
	}
	if _, err = packetConn.WriteTo([]byte("open"), destination.UDPAddr()); err != nil {
		t.Fatalf("expected packet conn write to succeed: %v", err)
	}
	err = stackDevice.UpdateConfiguration(Configuration{Addresses: []netip.Prefix{
		netip.MustParsePrefix("10.0.0.1/24"),
		netip.MustParsePrefix("2001:db8::1/64"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = udpConn.Write([]byte("kept")); err != nil {
		t.Fatalf("expected IPv4 UDP conn to stay open after IPv6 change: %v", err)
	}
	if _, err = packetConn.WriteTo([]byte("kept"), destination.UDPAddr()); err != nil {
		t.Fatalf("expected IPv4 packet conn to stay open after IPv6 change: %v", err)
	}
	err = stackDevice.UpdateConfiguration(Configuration{Addresses: []netip.Prefix{
		netip.MustParsePrefix("10.0.0.2/24"),
		netip.MustParsePrefix("2001:db8::1/64"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = udpConn.Write([]byte("closed")); err == nil {
		t.Fatal("expected UDP conn to be interrupted after IPv4 address change")
	}
	if _, err = packetConn.WriteTo([]byte("closed"), destination.UDPAddr()); err == nil {
		t.Fatal("expected packet conn to be interrupted after IPv4 address change")
	}
	freshPacketConn, err := stackDevice.ListenPacket(ctx, destination)
	if err != nil {
		t.Fatal(err)
	}
	defer freshPacketConn.Close()
	if _, err = freshPacketConn.WriteTo([]byte("fresh"), destination.UDPAddr()); err != nil {
		t.Fatalf("expected fresh packet conn write to succeed: %v", err)
	}
}

func TestStackDeviceKeepsUDPConnectionsOnMTUChange(t *testing.T) {
	ctx := context.Background()
	stackDevice := newAddressChangeTestDevice(t, ctx)
	defer stackDevice.Close()
	destination := M.ParseSocksaddrHostPort("1.1.1.1", 53)
	packetConn, err := stackDevice.ListenPacket(ctx, destination)
	if err != nil {
		t.Fatal(err)
	}
	err = stackDevice.UpdateConfiguration(Configuration{
		MTU:       1400,
		Addresses: []netip.Prefix{netip.MustParsePrefix("10.0.0.1/24")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = packetConn.WriteTo([]byte("kept"), destination.UDPAddr()); err != nil {
		t.Fatalf("expected packet conn to stay open after MTU change: %v", err)
	}
}
