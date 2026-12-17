package dialer

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/control"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestIsLinkScoped(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		address string
		scoped  bool
	}{
		{"fe80::1", true},
		{"fe80::1%eth0", true},
		{"ff02::1", true},
		{"ff01::1", true},
		{"2001:db8::1", false},
		{"::1", false},
		{"192.168.1.1", false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.address, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, testCase.scoped, isLinkScoped(netip.MustParseAddr(testCase.address)))
		})
	}
}

func TestDialInterfaceLinkLocalZone(t *testing.T) {
	t.Parallel()
	errAbort := errors.New("abort dial")
	testCases := []struct {
		name        string
		destination netip.Addr
		iifIndex    int
		wantAddress string
	}{
		{"link_local_unicast", netip.MustParseAddr("fe80::1"), 7, "[fe80::1%7]:80"},
		{"link_local_multicast", netip.MustParseAddr("ff02::1"), 9, "[ff02::1%9]:80"},
		{"existing_zone_preserved", netip.MustParseAddr("fe80::1%eth0"), 7, "[fe80::1%eth0]:80"},
		{"global_unicast_unchanged", netip.MustParseAddr("2001:db8::1"), 7, "[2001:db8::1]:80"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			var controlAddress string
			dialer := net.Dialer{
				Control: func(network, address string, conn syscall.RawConn) error {
					controlAddress = address
					return errAbort
				},
			}
			destination := M.SocksaddrFrom(testCase.destination, 80)
			iif := adapter.NetworkInterface{
				Interface: control.Interface{Name: "test0", Index: testCase.iifIndex},
			}
			conn, err := dialInterface(context.Background(), dialer, "udp", destination, iif, nil)
			require.Nil(t, conn)
			require.ErrorIs(t, err, errAbort)
			require.Contains(t, err.Error(), "dial test0 (")
			require.Equal(t, testCase.wantAddress, controlAddress)
		})
	}
}

func TestDialContextLinkLocalZoneWithBindInterface(t *testing.T) {
	t.Parallel()
	if !(C.IsLinux || C.IsDarwin || C.IsWindows) {
		t.Skip("`bind_interface` is only supported on Linux, macOS and Windows")
	}
	defaultDialer, err := NewDefault(context.Background(), option.DialerOptions{BindInterface: "lo"})
	require.NoError(t, err)
	require.Equal(t, "lo", defaultDialer.bindInterface)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn, err := defaultDialer.DialContext(ctx, "tcp", M.SocksaddrFrom(netip.MustParseAddr("fe80::1"), 1))
	if conn != nil {
		_ = conn.Close()
	}
	require.Error(t, err)
	require.Contains(t, err.Error(), "[fe80::1%lo]:1")
}
