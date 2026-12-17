//go:build linux

package process

import (
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"

	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestDumpSocketDiagTCP(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	first, err := (&net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 2)}}).Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer first.Close()
	second, err := (&net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 3), Port: int(M.AddrPortFromNet(first.LocalAddr()).Port())}}).Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer second.Close()
	destination := M.AddrPortFromNet(listener.Addr())
	for _, conn := range []net.Conn{second, first} {
		inode, uid, err := dumpSocketDiag(syscall.AF_INET, syscall.IPPROTO_TCP, M.AddrPortFromNet(conn.LocalAddr()), destination)
		require.NoError(t, err)
		require.Equal(t, socketInode(t, conn.(syscall.Conn)), inode)
		require.Equal(t, uint32(os.Getuid()), uid)
		inode, _, err = dumpSocketDiag(syscall.AF_INET, syscall.IPPROTO_TCP, M.AddrPortFromNet(conn.LocalAddr()), netip.AddrPort{})
		require.NoError(t, err)
		require.Equal(t, socketInode(t, conn.(syscall.Conn)), inode)
	}
	_, _, err = dumpSocketDiag(syscall.AF_INET, syscall.IPPROTO_TCP, netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 4}), M.AddrPortFromNet(first.LocalAddr()).Port()), destination)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestDumpSocketDiagUDP(t *testing.T) {
	t.Parallel()
	first, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 2)})
	require.NoError(t, err)
	defer first.Close()
	port := M.AddrPortFromNet(first.LocalAddr()).Port()
	second, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 3), Port: int(port)})
	require.NoError(t, err)
	defer second.Close()
	for _, conn := range []*net.UDPConn{second, first} {
		inode, _, err := dumpSocketDiag(syscall.AF_INET, syscall.IPPROTO_UDP, M.AddrPortFromNet(conn.LocalAddr()), netip.AddrPort{})
		require.NoError(t, err)
		require.Equal(t, socketInode(t, conn), inode)
	}
	_, _, err = dumpSocketDiag(syscall.AF_INET, syscall.IPPROTO_UDP, netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 4}), port), netip.AddrPort{})
	require.ErrorIs(t, err, ErrNotFound)

	wildcard, err := net.ListenUDP("udp4", &net.UDPAddr{})
	require.NoError(t, err)
	defer wildcard.Close()
	inode, _, err := dumpSocketDiag(syscall.AF_INET, syscall.IPPROTO_UDP, netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 4}), M.AddrPortFromNet(wildcard.LocalAddr()).Port()), netip.AddrPort{})
	require.NoError(t, err)
	require.Equal(t, socketInode(t, wildcard), inode)
}
