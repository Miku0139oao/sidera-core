//go:build linux

package process

import (
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// socketInode is shared by the Linux and Android test files in this package.
func socketInode(t *testing.T, conn syscall.Conn) uint32 {
	t.Helper()
	rawConn, err := conn.SyscallConn()
	require.NoError(t, err)
	var inode uint32
	err = rawConn.Control(func(fd uintptr) {
		var stat syscall.Stat_t
		require.NoError(t, syscall.Fstat(int(fd), &stat))
		inode = uint32(stat.Ino)
	})
	require.NoError(t, err)
	return inode
}

func TestQuerySocketDiagUDPExact(t *testing.T) {
	t.Parallel()
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)
	defer server.Close()

	client, err := net.DialUDP("udp4", nil, server.LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	defer client.Close()

	err = client.SetDeadline(time.Now().Add(time.Second))
	require.NoError(t, err)
	_, err = client.Write([]byte{0})
	require.NoError(t, err)

	err = server.SetReadDeadline(time.Now().Add(time.Second))
	require.NoError(t, err)
	buffer := make([]byte, 1)
	_, _, err = server.ReadFromUDP(buffer)
	require.NoError(t, err)

	source := addrPortFromUDPAddr(t, client.LocalAddr())
	destination := addrPortFromUDPAddr(t, client.RemoteAddr())

	fd, err := openSocketDiag()
	require.NoError(t, err)
	defer syscall.Close(fd)

	inode, uid, err := querySocketDiag(fd, packSocketDiagRequest(syscall.AF_INET, syscall.IPPROTO_UDP, source, destination, false))
	require.NoError(t, err)
	require.NotZero(t, inode)
	require.EqualValues(t, os.Getuid(), uid)
}

func addrPortFromUDPAddr(t *testing.T, addr net.Addr) netip.AddrPort {
	t.Helper()

	udpAddr, ok := addr.(*net.UDPAddr)
	require.True(t, ok)

	ip, ok := netip.AddrFromSlice(udpAddr.IP)
	require.True(t, ok)

	return netip.AddrPortFrom(ip.Unmap(), uint16(udpAddr.Port))
}

func TestProcessPathAllUsersFallback(t *testing.T) {
	t.Parallel()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer conn.Close()
	inode := socketInode(t, conn)
	executable, err := os.Executable()
	require.NoError(t, err)

	processPaths, err := buildProcessPathByUIDCache(processPathsAllUsers)
	require.NoError(t, err)
	require.Equal(t, []string{executable}, processPaths[inode])

	// A socket looked up under a uid that does not own it falls through to the
	// all-users scan instead of failing.
	cache := newUIDProcessPathCache(time.Second)
	paths, err := cache.findProcessPaths(inode, uint32(os.Getuid())+1)
	require.NoError(t, err)
	require.Equal(t, []string{executable}, paths)
}
