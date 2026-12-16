package dialer

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func tunUDPContext(sourcePort uint16) context.Context {
	return adapter.WithContext(context.Background(), &adapter.InboundContext{
		InboundType: C.TypeTun,
		Network:     N.NetworkUDP,
		Source:      M.ParseSocksaddrHostPort("169.254.10.1", sourcePort),
	})
}

// nextPort returns the port after port, wrapping from 65535 to 1 instead of
// the invalid port 0.
func nextPort(port uint16) uint16 {
	next := port + 1
	if next == 0 {
		next = 1
	}
	return next
}

func TestNextPortWrapsToValidPort(t *testing.T) {
	if got := nextPort(65535); got != 1 {
		t.Fatalf("nextPort(65535) = %d, want 1", got)
	}
	if got := nextPort(5000); got != 5001 {
		t.Fatalf("nextPort(5000) = %d, want 5001", got)
	}
}

func TestAvoidDarwinTunUDPPortRebindsWildcardSocket(t *testing.T) {
	var listenConfig net.ListenConfig
	testCases := []struct {
		name    string
		network string
		address string
		ipv6    bool
	}{
		{name: "udp4", network: "udp4", address: "0.0.0.0:0"},
		{name: "udp6", network: "udp", address: "[::]:0", ipv6: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			first, err := listenConfig.ListenPacket(context.Background(), testCase.network, testCase.address)
			if err != nil {
				if testCase.ipv6 {
					t.Skipf("IPv6 unavailable: %v", err)
				}
				t.Fatalf("ListenPacket: %v", err)
			}
			firstPort := first.LocalAddr().(*net.UDPAddr).Port
			got, err := avoidDarwinTunUDPPort(tunUDPContext(uint16(firstPort)), first, func() (net.PacketConn, error) {
				return listenConfig.ListenPacket(context.Background(), testCase.network, testCase.address)
			})
			if err != nil {
				first.Close()
				t.Fatalf("avoidDarwinTunUDPPort: %v", err)
			}
			defer got.Close()
			gotPort := got.LocalAddr().(*net.UDPAddr).Port
			if gotPort == firstPort {
				t.Fatalf("expected rebound port != %d, got %d", firstPort, gotPort)
			}
			if err := first.Close(); err == nil {
				t.Fatalf("expected colliding socket to be closed")
			}
		})
	}
}

func TestAvoidDarwinTunUDPPortSkipsRebind(t *testing.T) {
	var listenConfig net.ListenConfig
	first, err := listenConfig.ListenPacket(context.Background(), "udp4", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	defer first.Close()
	firstPort := uint16(first.LocalAddr().(*net.UDPAddr).Port)
	testCases := []struct {
		name string
		ctx  context.Context
	}{
		{
			name: "no metadata",
			ctx:  context.Background(),
		},
		{
			name: "non-tun inbound",
			ctx: adapter.WithContext(context.Background(), &adapter.InboundContext{
				InboundType: "socks",
				Network:     N.NetworkUDP,
				Source:      M.ParseSocksaddrHostPort("169.254.10.1", firstPort),
			}),
		},
		{
			name: "non-udp network",
			ctx: adapter.WithContext(context.Background(), &adapter.InboundContext{
				InboundType: C.TypeTun,
				Network:     N.NetworkTCP,
				Source:      M.ParseSocksaddrHostPort("169.254.10.1", firstPort),
			}),
		},
		{
			name: "zero source port",
			ctx:  tunUDPContext(0),
		},
		{
			name: "different source port",
			ctx:  tunUDPContext(nextPort(firstPort)),
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := avoidDarwinTunUDPPort(testCase.ctx, first, func() (net.PacketConn, error) {
				t.Fatal("unexpected rebind")
				return nil, nil
			})
			if err != nil || got != first {
				t.Fatalf("got (%v, %v), want original conn", got, err)
			}
		})
	}
}

func TestAvoidDarwinTunUDPPortSkipsSpecificBindAddress(t *testing.T) {
	var listenConfig net.ListenConfig
	bound, err := listenConfig.ListenPacket(context.Background(), "udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	defer bound.Close()
	boundPort := uint16(bound.LocalAddr().(*net.UDPAddr).Port)
	got, err := avoidDarwinTunUDPPort(tunUDPContext(boundPort), bound, func() (net.PacketConn, error) {
		t.Fatal("unexpected rebind for specific bind address")
		return nil, nil
	})
	if err != nil || got != bound {
		t.Fatalf("got (%v, %v), want original conn", got, err)
	}
}

func TestAvoidDarwinTunUDPPortKeepsSocketOnRebindError(t *testing.T) {
	var listenConfig net.ListenConfig
	first, err := listenConfig.ListenPacket(context.Background(), "udp4", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	firstPort := uint16(first.LocalAddr().(*net.UDPAddr).Port)
	got, err := avoidDarwinTunUDPPort(tunUDPContext(firstPort), first, func() (net.PacketConn, error) {
		return nil, errors.New("rebind failed")
	})
	if err != nil {
		first.Close()
		t.Fatalf("avoidDarwinTunUDPPort: %v", err)
	}
	if got != first {
		got.Close()
		first.Close()
		t.Fatalf("expected original conn to be kept")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("expected original socket to stay open: %v", err)
	}
}
