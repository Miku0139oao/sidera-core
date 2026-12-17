package listener

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type udpIntegrityPacketHandler struct {
	packets chan []byte
}

func (h *udpIntegrityPacketHandler) NewPacket(buffer *buf.Buffer, source M.Socksaddr) {
	packet := append([]byte(nil), buffer.Bytes()...)
	h.packets <- packet
}

type closeFromPacketHandler struct {
	listener *Listener
	closeErr chan error
}

func (h *closeFromPacketHandler) NewPacket(buffer *buf.Buffer, source M.Socksaddr) {
	select {
	case h.closeErr <- h.listener.Close():
	default:
	}
}

func TestListenerCloseFromPacketHandlerDoesNotDeadlock(t *testing.T) {
	handler := &closeFromPacketHandler{closeErr: make(chan error, 1)}
	listener := New(Options{
		Context: context.Background(),
		Logger:  logger.NOP(),
		Network: []string{N.NetworkUDP},
		Listen: option.ListenOptions{
			Listen: common.Ptr(badoption.Addr(netip.MustParseAddr("127.0.0.1"))),
		},
		PacketHandler: handler,
	})
	handler.listener = listener
	require.NoError(t, listener.Start())
	t.Cleanup(func() { _ = listener.Close() })

	client, err := net.DialUDP("udp", nil, listener.UDPConn().LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	_, err = client.Write([]byte("close"))
	require.NoError(t, err)

	select {
	case err := <-handler.closeErr:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Close called from the packet handler deadlocked")
	}
	// External callers still observe completed teardown on later Close calls.
	require.NoError(t, listener.Close())
}

// isDatagramTooLarge reports the EMSGSIZE error the kernel returns when a
// datagram does not fit the sender's socket send buffer.
func isDatagramTooLarge(err error) bool {
	return errors.Is(err, syscall.EMSGSIZE)
}

func TestUDPListenerDeliversExactDatagramOrCountsTruncatedDrop(t *testing.T) {
	handler := &udpIntegrityPacketHandler{packets: make(chan []byte, 8)}
	listener := New(Options{
		Context: context.Background(),
		Logger:  logger.NOP(),
		Network: []string{N.NetworkUDP},
		Listen: option.ListenOptions{
			Listen:      common.Ptr(badoption.Addr(netip.MustParseAddr("127.0.0.1"))),
			UDPFragment: common.Ptr(true),
		},
		PacketHandler: handler,
	})
	require.NoError(t, listener.Start())
	t.Cleanup(func() { require.NoError(t, listener.Close()) })

	client, err := net.DialUDP("udp", nil, listener.UDPConn().LocalAddr().(*net.UDPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	for _, size := range []int{8193, 16385, 65507} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			payload := bytes.Repeat([]byte{byte(size), byte(size >> 8), byte(size >> 16)}, (size+2)/3)[:size]
			beforeDrops := listener.UDPTruncatedPackets()
			_, err = client.Write(payload)
			if isDatagramTooLarge(err) {
				// The host socket buffer is smaller than the datagram, so the
				// kernel rejected it before the listener ever saw it. That is a
				// property of this runner, not of the listener.
				t.Skipf("write of %d bytes rejected by the host socket buffer: %v", size, err)
			}
			require.NoError(t, err)
			deadline := time.NewTimer(2 * time.Second)
			defer deadline.Stop()
			for {
				select {
				case received := <-handler.packets:
					require.Equal(t, payload, received, "a truncated prefix must never reach the handler")
					return
				case <-deadline.C:
					require.Greater(t, listener.UDPTruncatedPackets(), beforeDrops, "a missing oversized datagram must be an observed truncated drop")
					return
				case <-time.After(5 * time.Millisecond):
					if listener.UDPTruncatedPackets() > beforeDrops {
						select {
						case received := <-handler.packets:
							require.Equal(t, payload, received, "a counted truncated datagram was also forwarded")
						default:
						}
						return
					}
				}
			}
		})
	}
}

type recordingLogger struct {
	logger.ContextLogger
	access sync.Mutex
	errors []string
}

func (l *recordingLogger) Error(args ...any) {
	l.access.Lock()
	l.errors = append(l.errors, fmt.Sprint(args...))
	l.access.Unlock()
}

func (l *recordingLogger) ErrorContext(_ context.Context, args ...any) {
	l.Error(args...)
}

func (l *recordingLogger) errorCount() int {
	l.access.Lock()
	defer l.access.Unlock()
	return len(l.errors)
}

func TestIsPacketTooBig(t *testing.T) {
	var oversized, other error
	if runtime.GOOS == "windows" {
		oversized = &net.OpError{Op: "write", Net: "udp", Err: syscall.Errno(10040)}
		// Go's syscall.EMSGSIZE on Windows is an invented application error,
		// not WSAEMSGSIZE, so matching it would never detect the real error.
		other = &net.OpError{Op: "write", Net: "udp", Err: syscall.EMSGSIZE}
	} else {
		oversized = &net.OpError{Op: "write", Net: "udp", Err: os.NewSyscallError("sendmmsg", syscall.EMSGSIZE)}
		other = &net.OpError{Op: "write", Net: "udp", Err: os.NewSyscallError("sendmmsg", syscall.EINVAL)}
	}
	require.True(t, isPacketTooBig(oversized))
	require.False(t, isPacketTooBig(other))
	require.False(t, isPacketTooBig(nil))
}

func TestHandleUDPWriteError(t *testing.T) {
	var oversized, other error
	if runtime.GOOS == "windows" {
		oversized = fmt.Errorf("write back: %w", syscall.Errno(10040))
		other = fmt.Errorf("write back: %w", syscall.Errno(10054))
	} else {
		oversized = fmt.Errorf("write back: %w", syscall.EMSGSIZE)
		other = fmt.Errorf("write back: %w", syscall.EINVAL)
	}
	logger := &recordingLogger{ContextLogger: logger.NOP()}
	listener := &Listener{logger: logger}

	// A datagram that does not fit is dropped silently and the loop keeps going.
	require.False(t, listener.handleUDPWriteError(nil))
	require.False(t, listener.handleUDPWriteError(oversized))
	require.Zero(t, logger.errorCount())

	// Other write errors are logged and the loop keeps going as well.
	require.False(t, listener.handleUDPWriteError(other))
	require.Equal(t, 1, logger.errorCount())

	// Closing the listener during a write error stops the loop quietly.
	listener.shutdown.Store(true)
	require.True(t, listener.handleUDPWriteError(&net.OpError{Op: "write", Net: "udp", Err: net.ErrClosed}))
	require.Equal(t, 1, logger.errorCount())
}
