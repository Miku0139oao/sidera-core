//go:build linux && !android

package process

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"

	"github.com/Miku0139oao/sidera-core/log"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// A dual-stack IPv6 socket connected to an IPv4 endpoint, as created by Java
// and .NET runtimes, is listed only in the AF_INET6 inet_diag table with the
// v4-mapped local address. Process search receives plain IPv4 endpoints, so
// the resolver must still find the socket.
func TestResolveSocketByNetlinkIPv4Mapped(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	peer, err := net.ListenPacket("udp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer peer.Close()

	searcher, err := NewSearcher(Config{Logger: log.NewNOPFactory().NewLogger("test")})
	require.NoError(t, err)
	defer searcher.Close()
	linuxProcessSearcher := searcher.(*linuxSearcher)

	testCases := []struct {
		name       string
		network    string
		localAddr  net.Addr
		remoteAddr net.Addr
	}{
		{"tcp", N.NetworkTCP, &net.TCPAddr{IP: net.IPv6zero}, listener.Addr()},
		{"udp", N.NetworkUDP, &net.UDPAddr{IP: net.IPv6zero}, peer.LocalAddr()},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			conn, err := (&net.Dialer{LocalAddr: testCase.localAddr}).Dial(testCase.network, testCase.remoteAddr.String())
			if errors.Is(err, syscall.EAFNOSUPPORT) {
				t.Skip("no IPv6 sockets here")
			}
			require.NoError(t, err)
			defer conn.Close()

			// Go renders v4-mapped addresses in their plain IPv4 form, which is
			// the same shape inbound listeners and the TUN stack report.
			source := netip.MustParseAddrPort(conn.LocalAddr().String())
			destination := netip.MustParseAddrPort(testCase.remoteAddr.String())
			require.True(t, source.Addr().Is4())
			require.True(t, destination.Addr().Is4())

			inode, uid, err := linuxProcessSearcher.resolveSocketByNetlink(testCase.network, source, destination)
			require.NoError(t, err)
			require.Equal(t, uint32(os.Getuid()), uid)
			require.Equal(t, socketInode(t, conn.(syscall.Conn)), inode)
		})
	}
}
