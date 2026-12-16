//go:build linux && !android

package process

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

// A dual-stack IPv6 socket connected to an IPv4 endpoint, as created by Java
// and .NET runtimes, is listed only in the AF_INET6 inet_diag table with the
// v4-mapped local address. Process search receives plain IPv4 endpoints, so
// the resolver must still find the socket: the AF_INET exact lookup cannot see
// it, and resolution goes through the dump fallback that also dumps the
// AF_INET6 table by local port and matches the unmapped endpoints.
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

func TestLinuxSearcherFindProcessInfo(t *testing.T) {
	t.Parallel()
	searcher, err := NewSearcher(Config{Logger: log.NewNOPFactory().NewLogger("test")})
	require.NoError(t, err)
	defer searcher.Close()
	executable, err := os.Executable()
	require.NoError(t, err)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	tcpConn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer tcpConn.Close()
	info, err := searcher.FindProcessInfo(context.Background(), N.NetworkTCP, M.AddrPortFromNet(tcpConn.LocalAddr()), M.AddrPortFromNet(listener.Addr()))
	require.NoError(t, err)
	require.Equal(t, []string{executable}, info.ProcessPaths)
	require.Equal(t, executable, info.ProcessPath)
	require.Equal(t, int32(os.Getuid()), info.UserId)

	udpConn, err := net.ListenUDP("udp4", &net.UDPAddr{})
	require.NoError(t, err)
	defer udpConn.Close()
	info, err = searcher.FindProcessInfo(context.Background(), N.NetworkUDP, netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), M.AddrPortFromNet(udpConn.LocalAddr()).Port()), netip.AddrPortFrom(netip.AddrFrom4([4]byte{127, 0, 0, 1}), 53))
	require.NoError(t, err)
	require.Equal(t, []string{executable}, info.ProcessPaths)
	require.Equal(t, executable, info.ProcessPath)
}

func TestLinuxSearcherReportsEveryProcessSharingSocket(t *testing.T) {
	t.Parallel()
	sleepPath, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("sleep binary not available: ", err)
	}
	executable, err := os.Executable()
	require.NoError(t, err)

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	client, err := net.Dial("tcp4", listener.Addr().String())
	require.NoError(t, err)
	defer client.Close()
	// Duplicate the descriptor so a second process holds the same socket.
	socketFile, err := client.(*net.TCPConn).File()
	require.NoError(t, err)
	defer socketFile.Close()

	child := exec.Command(sleepPath, "30")
	child.ExtraFiles = []*os.File{socketFile}
	require.NoError(t, child.Start())
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	childPath, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", child.Process.Pid))
	require.NoError(t, err)

	searcher, err := NewSearcher(Config{Logger: log.NewNOPFactory().NewLogger("test")})
	require.NoError(t, err)
	defer searcher.Close()

	source := netip.MustParseAddrPort(client.LocalAddr().String())
	destination := netip.MustParseAddrPort(listener.Addr().String())
	var info *adapter.ConnectionOwner
	deadline := time.Now().Add(2 * time.Second)
	for {
		info, err = searcher.FindProcessInfo(context.Background(), N.NetworkTCP, source, destination)
		if err == nil && len(info.ProcessPaths) >= 2 || time.Now().After(deadline) {
			break
		}
		searcher.ResetCache()
		time.Sleep(50 * time.Millisecond)
	}
	require.NoError(t, err)
	require.Len(t, info.ProcessPaths, 2)
	require.Equal(t, info.ProcessPaths[0], info.ProcessPath)
	require.Contains(t, info.ProcessPaths, executable)
	require.Contains(t, info.ProcessPaths, childPath)
}

func TestProcessPathOfReplacedExecutable(t *testing.T) {
	t.Parallel()
	sleepPath, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("sleep binary not available: ", err)
	}
	content, err := os.ReadFile(sleepPath)
	require.NoError(t, err)
	tmpPath := filepath.Join(t.TempDir(), "sleep")
	require.NoError(t, os.WriteFile(tmpPath, content, 0o755))

	socketConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	inode := socketInode(t, socketConn)
	socketFile, err := socketConn.File()
	require.NoError(t, err)

	child := exec.Command(tmpPath, "30")
	child.ExtraFiles = []*os.File{socketFile}
	require.NoError(t, child.Start())
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	require.NoError(t, socketFile.Close())
	require.NoError(t, socketConn.Close())
	// Removing the running executable makes /proc/<pid>/exe report the path
	// with a " (deleted)" suffix.
	require.NoError(t, os.Remove(tmpPath))

	var processPaths []string
	deadline := time.Now().Add(2 * time.Second)
	for {
		allPaths, err := buildProcessPathByUIDCache(processPathsAllUsers)
		require.NoError(t, err)
		processPaths = allPaths[inode]
		if len(processPaths) > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, []string{tmpPath}, processPaths)
}
