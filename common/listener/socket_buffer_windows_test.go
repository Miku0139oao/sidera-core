//go:build windows

package listener

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

func windowsSocketBufferSize(t *testing.T, conn *net.UDPConn, option int) int {
	t.Helper()
	rawConn, err := conn.SyscallConn()
	require.NoError(t, err)
	var size int
	var socketErr error
	err = rawConn.Control(func(fd uintptr) {
		size, socketErr = windows.GetsockoptInt(windows.Handle(fd), windows.SOL_SOCKET, option)
	})
	require.NoError(t, err)
	require.NoError(t, socketErr)
	return size
}

func requireLargerUDPSocketBuffer(t *testing.T, conn net.PacketConn) {
	t.Helper()
	udpConn, loaded := conn.(*net.UDPConn)
	require.True(t, loaded)
	baselineConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer baselineConn.Close()
	require.Greater(t, windowsSocketBufferSize(t, udpConn, windows.SO_RCVBUF), windowsSocketBufferSize(t, baselineConn, windows.SO_RCVBUF))
	require.Greater(t, windowsSocketBufferSize(t, udpConn, windows.SO_SNDBUF), windowsSocketBufferSize(t, baselineConn, windows.SO_SNDBUF))
}

func newSocketBufferTestListener() *Listener {
	return New(Options{
		Context: context.Background(),
		Logger:  logger.NOP(),
		Network: []string{N.NetworkUDP},
		Listen: option.ListenOptions{
			Listen: common.Ptr(badoption.Addr(netip.MustParseAddr("127.0.0.1"))),
		},
	})
}

func TestListenUDPAppliesSocketBuffer(t *testing.T) {
	listener := newSocketBufferTestListener()
	udpConn, err := listener.ListenUDP()
	require.NoError(t, err)
	t.Cleanup(func() { _ = udpConn.Close() })
	require.Equal(t, 8<<20, UDPSocketBufferSize())
	requireLargerUDPSocketBuffer(t, udpConn)
}

func TestListenPacketAppliesSocketBuffer(t *testing.T) {
	listener := newSocketBufferTestListener()
	packetConn, err := listener.ListenPacket(net.ListenConfig{}, context.Background(), N.NetworkUDP, "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = packetConn.Close() })
	requireLargerUDPSocketBuffer(t, packetConn)
}
