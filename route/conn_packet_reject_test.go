package route

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/canceler"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type queuedRejectPacketConn struct {
	access   sync.Mutex
	packets  [][]byte
	readPos  int
	closed   atomic.Bool
	deadline atomic.Bool
}

func newQueuedRejectPacketConn(packetCount int) *queuedRejectPacketConn {
	packets := make([][]byte, packetCount)
	for index := range packets {
		packets[index] = []byte{byte(index + 1)}
	}
	return &queuedRejectPacketConn{packets: packets}
}

func (c *queuedRejectPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	c.access.Lock()
	defer c.access.Unlock()
	if c.readPos >= len(c.packets) {
		return M.Socksaddr{}, io.EOF
	}
	_, err := buffer.Write(c.packets[c.readPos])
	c.readPos++
	if err != nil {
		return M.Socksaddr{}, err
	}
	return M.Socksaddr{Port: 443}, nil
}

func (c *queuedRejectPacketConn) WritePacket(*buf.Buffer, M.Socksaddr) error { return nil }

func (c *queuedRejectPacketConn) Close() error {
	c.closed.Store(true)
	return nil
}

func (c *queuedRejectPacketConn) LocalAddr() net.Addr              { return nil }
func (c *queuedRejectPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *queuedRejectPacketConn) SetWriteDeadline(time.Time) error { return nil }

func (c *queuedRejectPacketConn) SetReadDeadline(time.Time) error {
	c.deadline.Store(true)
	return nil
}

func (c *queuedRejectPacketConn) reads() int {
	c.access.Lock()
	defer c.access.Unlock()
	return c.readPos
}

type blockingRejectPacketConn struct {
	entered           chan struct{}
	enterOnce         sync.Once
	blocked           chan struct{}
	blockOnce         sync.Once
	expired           chan struct{}
	expireOnce        sync.Once
	closedCh          chan struct{}
	closeOnce         sync.Once
	immediateDeadline time.Duration
	packets           [][]byte
	readPos           atomic.Int32
}

func newBlockingRejectPacketConn(immediateDeadline time.Duration) *blockingRejectPacketConn {
	return newBlockingRejectPacketConnWithPackets(immediateDeadline)
}

func newBlockingRejectPacketConnWithPackets(immediateDeadline time.Duration, packets ...[]byte) *blockingRejectPacketConn {
	return &blockingRejectPacketConn{
		entered:           make(chan struct{}),
		blocked:           make(chan struct{}),
		expired:           make(chan struct{}),
		closedCh:          make(chan struct{}),
		immediateDeadline: immediateDeadline,
		packets:           packets,
	}
}

func (c *blockingRejectPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	c.enterOnce.Do(func() { close(c.entered) })
	readPos := int(c.readPos.Load())
	if readPos < len(c.packets) {
		c.readPos.Store(int32(readPos + 1))
		_, err := buffer.Write(c.packets[readPos])
		if err != nil {
			return M.Socksaddr{}, err
		}
		return M.Socksaddr{Port: 443}, nil
	}
	c.blockOnce.Do(func() { close(c.blocked) })
	select {
	case <-c.closedCh:
		return M.Socksaddr{}, net.ErrClosed
	case <-c.expired:
		return M.Socksaddr{}, os.ErrDeadlineExceeded
	}
}

func (c *blockingRejectPacketConn) WritePacket(*buf.Buffer, M.Socksaddr) error { return nil }

// Close must be safe to call concurrently from the drain's cancellation
// callback and from CloseOnHandshakeFailure.
func (c *blockingRejectPacketConn) Close() error {
	c.closeOnce.Do(func() { close(c.closedCh) })
	return nil
}

func (c *blockingRejectPacketConn) LocalAddr() net.Addr              { return nil }
func (c *blockingRejectPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *blockingRejectPacketConn) SetWriteDeadline(time.Time) error { return nil }

func (c *blockingRejectPacketConn) SetReadDeadline(deadline time.Time) error {
	if !deadline.IsZero() && time.Until(deadline) <= c.immediateDeadline {
		c.expireOnce.Do(func() { close(c.expired) })
	}
	return nil
}

func (c *blockingRejectPacketConn) reads() int {
	return int(c.readPos.Load())
}

func (c *blockingRejectPacketConn) isClosed() bool {
	select {
	case <-c.closedCh:
		return true
	default:
		return false
	}
}

// noDeadlineRejectPacketConn behaves like a packet connection that cannot
// support read deadlines, forcing canceler.NewPacketConn onto its
// TimerPacketConn fallback.
type noDeadlineRejectPacketConn struct {
	*blockingRejectPacketConn
}

func (c *noDeadlineRejectPacketConn) SetReadDeadline(time.Time) error {
	return errors.New("read deadlines are not supported")
}

type packetRejectTestLogger struct {
	logger.ContextLogger
	access sync.Mutex
	debug  []string
	errors []string
}

func newPacketRejectTestLogger() *packetRejectTestLogger {
	return &packetRejectTestLogger{ContextLogger: logger.NOP()}
}

func (l *packetRejectTestLogger) DebugContext(_ context.Context, args ...any) {
	l.access.Lock()
	l.debug = append(l.debug, fmt.Sprint(args...))
	l.access.Unlock()
}

func (l *packetRejectTestLogger) ErrorContext(_ context.Context, args ...any) {
	l.access.Lock()
	l.errors = append(l.errors, fmt.Sprint(args...))
	l.access.Unlock()
}

func (l *packetRejectTestLogger) debugMessages() []string {
	l.access.Lock()
	defer l.access.Unlock()
	return append([]string(nil), l.debug...)
}

func (l *packetRejectTestLogger) errorMessages() []string {
	l.access.Lock()
	defer l.access.Unlock()
	return append([]string(nil), l.errors...)
}

var (
	_ N.PacketConn         = (*queuedRejectPacketConn)(nil)
	_ N.PacketConn         = (*blockingRejectPacketConn)(nil)
	_ N.PacketConn         = (*noDeadlineRejectPacketConn)(nil)
	_ logger.ContextLogger = (*packetRejectTestLogger)(nil)
)

func shortenPacketRejectDrainTimeout(t *testing.T, timeout time.Duration) {
	t.Helper()
	previous := packetRejectDrainTimeout
	packetRejectDrainTimeout = func() time.Duration { return timeout }
	t.Cleanup(func() { packetRejectDrainTimeout = previous })
}

func rejectedPacketConnectionContext(udpConnect bool) adapter.InboundContext {
	return adapter.InboundContext{
		Destination: M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443},
		UDPConnect:  udpConnect,
	}
}

func TestNewPacketConnectionRejectedDrainsBeforeClose(t *testing.T) {
	rejectedErr := E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443")
	t.Run("udp_connect", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, 20*time.Millisecond)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		defer manager.Close()
		packetConn := newQueuedRejectPacketConn(3)
		var (
			onCloseCalled  bool
			onCloseErr     error
			drainedAtClose int
		)
		manager.NewPacketConnection(t.Context(), &capturingConnDialer{dialErr: rejectedErr}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
			onCloseCalled = true
			onCloseErr = err
			drainedAtClose = packetConn.reads()
		})
		require.True(t, onCloseCalled)
		require.ErrorIs(t, onCloseErr, adapter.ErrPacketConnectionRejected)
		require.ErrorContains(t, onCloseErr, "Xray Vision rejects UDP/443")
		require.ErrorContains(t, onCloseErr, "open packet connection to 1.1.1.1:443")
		require.Equal(t, 3, packetConn.reads())
		require.Equal(t, 3, drainedAtClose, "in-flight packets must be drained before onClose is reported")
		require.True(t, packetConn.closed.Load())
		require.True(t, packetConn.deadline.Load())
		debugMessages := testLogger.debugMessages()
		require.Len(t, debugMessages, 1)
		require.ErrorContains(t, errors.New(debugMessages[0]), "Xray Vision rejects UDP/443")
		require.Empty(t, testLogger.errorMessages())
	})
	t.Run("listen_packet", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, 20*time.Millisecond)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		defer manager.Close()
		packetConn := newQueuedRejectPacketConn(2)
		var (
			onCloseCalled  bool
			onCloseErr     error
			drainedAtClose int
		)
		manager.NewPacketConnection(t.Context(), &capturingPacketDialer{listenErr: rejectedErr}, packetConn, rejectedPacketConnectionContext(false), func(err error) {
			onCloseCalled = true
			onCloseErr = err
			drainedAtClose = packetConn.reads()
		})
		require.True(t, onCloseCalled)
		require.ErrorIs(t, onCloseErr, adapter.ErrPacketConnectionRejected)
		require.ErrorContains(t, onCloseErr, "Xray Vision rejects UDP/443")
		require.ErrorContains(t, onCloseErr, "listen packet connection using ")
		require.Equal(t, 2, packetConn.reads())
		require.Equal(t, 2, drainedAtClose, "in-flight packets must be drained before onClose is reported")
		require.True(t, packetConn.closed.Load())
		require.Len(t, testLogger.debugMessages(), 1)
		require.Empty(t, testLogger.errorMessages())
	})
}

func TestNewPacketConnectionRejectedDrainStopsAfterTimeout(t *testing.T) {
	shortenPacketRejectDrainTimeout(t, 20*time.Millisecond)
	testLogger := newPacketRejectTestLogger()
	manager := NewConnectionManager(testLogger)
	defer manager.Close()
	packetConn := newBlockingRejectPacketConn(time.Second)
	closed := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		manager.NewPacketConnection(t.Context(), &capturingPacketDialer{
			listenErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
		}, packetConn, rejectedPacketConnectionContext(false), func(err error) {
			closed <- err
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("drain did not stop after the injectable drain timeout")
	}
	select {
	case err := <-closed:
		require.ErrorIs(t, err, adapter.ErrPacketConnectionRejected)
	case <-time.After(time.Second):
		t.Fatal("onClose was not invoked after draining")
	}
	require.True(t, packetConn.isClosed())
	require.Len(t, testLogger.debugMessages(), 1)
	require.Empty(t, testLogger.errorMessages())
}

func TestNewPacketConnectionRejectedDrainStopsOnContextCancel(t *testing.T) {
	shortenPacketRejectDrainTimeout(t, time.Hour)
	testLogger := newPacketRejectTestLogger()
	manager := NewConnectionManager(testLogger)
	defer manager.Close()
	packetConn := newBlockingRejectPacketConn(time.Second)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	closed := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		manager.NewPacketConnection(ctx, &capturingConnDialer{
			dialErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
		}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
			closed <- err
		})
		close(done)
	}()
	select {
	case <-packetConn.entered:
	case <-time.After(time.Second):
		t.Fatal("drain did not start reading the inbound packet connection")
	}
	select {
	case <-done:
		t.Fatal("drain finished before the context was canceled")
	default:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("drain did not stop after the context was canceled")
	}
	select {
	case err := <-closed:
		require.ErrorIs(t, err, adapter.ErrPacketConnectionRejected)
	case <-time.After(time.Second):
		t.Fatal("onClose was not invoked after cancellation")
	}
	require.True(t, packetConn.isClosed())
	require.Len(t, testLogger.debugMessages(), 1)
	require.Empty(t, testLogger.errorMessages())
}

func TestNewPacketConnectionNonRejectedErrorDoesNotDrain(t *testing.T) {
	dialErr := errors.New("dial failed")
	t.Run("udp_connect", func(t *testing.T) {
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		defer manager.Close()
		packetConn := newQueuedRejectPacketConn(3)
		var (
			onCloseCalled bool
			onCloseErr    error
		)
		manager.NewPacketConnection(t.Context(), &capturingConnDialer{dialErr: dialErr}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
			onCloseCalled = true
			onCloseErr = err
		})
		require.True(t, onCloseCalled)
		require.ErrorIs(t, onCloseErr, dialErr)
		require.NotErrorIs(t, onCloseErr, adapter.ErrPacketConnectionRejected)
		require.ErrorContains(t, onCloseErr, "open packet connection to 1.1.1.1:443")
		require.Zero(t, packetConn.reads(), "non-rejected errors must not drain the inbound packet connection")
		require.True(t, packetConn.closed.Load())
		require.Empty(t, testLogger.debugMessages())
		errorMessages := testLogger.errorMessages()
		require.Len(t, errorMessages, 1)
		require.ErrorContains(t, errors.New(errorMessages[0]), "dial failed")
	})
	t.Run("listen_packet", func(t *testing.T) {
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		defer manager.Close()
		packetConn := newQueuedRejectPacketConn(3)
		var (
			onCloseCalled bool
			onCloseErr    error
		)
		manager.NewPacketConnection(t.Context(), &capturingPacketDialer{listenErr: dialErr}, packetConn, rejectedPacketConnectionContext(false), func(err error) {
			onCloseCalled = true
			onCloseErr = err
		})
		require.True(t, onCloseCalled)
		require.ErrorIs(t, onCloseErr, dialErr)
		require.NotErrorIs(t, onCloseErr, adapter.ErrPacketConnectionRejected)
		require.ErrorContains(t, onCloseErr, "listen packet connection using ")
		require.Zero(t, packetConn.reads(), "non-rejected errors must not drain the inbound packet connection")
		require.True(t, packetConn.closed.Load())
		require.Empty(t, testLogger.debugMessages())
		require.Len(t, testLogger.errorMessages(), 1)
	})
}

func waitRejectDrainBlocked(t *testing.T, packetConn *blockingRejectPacketConn, expectedReads int) {
	t.Helper()
	select {
	case <-packetConn.blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("drain did not consume the queued packets and block")
	}
	require.Equal(t, expectedReads, packetConn.reads())
}

func waitRejectDrainDone(t *testing.T, done <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal(message)
	}
}

func requireRejectedOnClose(t *testing.T, closed <-chan error, fragments ...string) {
	t.Helper()
	select {
	case err := <-closed:
		require.ErrorIs(t, err, adapter.ErrPacketConnectionRejected)
		for _, fragment := range fragments {
			require.ErrorContains(t, err, fragment)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("onClose was not invoked")
	}
}

func TestNewPacketConnectionRejectedDrainStopsPromptlyAfterPacket(t *testing.T) {
	t.Run("context_cancel", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, time.Hour)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		packetConn := newBlockingRejectPacketConnWithPackets(time.Second, []byte{1})
		t.Cleanup(func() {
			_ = packetConn.Close()
			_ = manager.Close()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		closed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			manager.NewPacketConnection(ctx, &capturingConnDialer{
				dialErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
			}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
				closed <- err
			})
			close(done)
		}()
		waitRejectDrainBlocked(t, packetConn, 1)
		select {
		case <-done:
			t.Fatal("drain finished before the context was canceled")
		default:
		}
		cancel()
		waitRejectDrainDone(t, done, "drain did not stop promptly after context cancellation once a packet was drained")
		requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "open packet connection to 1.1.1.1:443")
		require.True(t, packetConn.isClosed())
		require.Len(t, testLogger.debugMessages(), 1)
		require.Empty(t, testLogger.errorMessages())
	})
	t.Run("manager_close", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, time.Hour)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		packetConn := newBlockingRejectPacketConnWithPackets(time.Second, []byte{1})
		closed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			manager.NewPacketConnection(t.Context(), &capturingPacketDialer{
				listenErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
			}, packetConn, rejectedPacketConnectionContext(false), func(err error) {
				closed <- err
			})
			close(done)
		}()
		waitRejectDrainBlocked(t, packetConn, 1)
		managerClosed := make(chan struct{})
		go func() {
			_ = manager.Close()
			close(managerClosed)
		}()
		select {
		case <-managerClosed:
		case <-time.After(2 * time.Second):
			_ = packetConn.Close()
			t.Fatal("ConnectionManager.Close did not return promptly after a packet was drained")
		}
		waitRejectDrainDone(t, done, "rejected packet connection did not finish after manager close")
		requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "listen packet connection using ")
		require.True(t, packetConn.isClosed())
		require.Len(t, testLogger.debugMessages(), 1)
		require.Empty(t, testLogger.errorMessages())
	})
}

func TestNewPacketConnectionRejectedDrainUnblocksConnWithoutDeadlineSupport(t *testing.T) {
	newNoDeadlineConn := func() *noDeadlineRejectPacketConn {
		return &noDeadlineRejectPacketConn{blockingRejectPacketConn: newBlockingRejectPacketConn(time.Second)}
	}
	t.Run("context_cancel", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, time.Hour)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		packetConn := newNoDeadlineConn()
		t.Cleanup(func() {
			_ = packetConn.Close()
			_ = manager.Close()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		closed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			manager.NewPacketConnection(ctx, &capturingConnDialer{
				dialErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
			}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
				closed <- err
			})
			close(done)
		}()
		waitRejectDrainBlocked(t, packetConn.blockingRejectPacketConn, 0)
		select {
		case <-done:
			t.Fatal("drain finished before the context was canceled")
		default:
		}
		cancel()
		waitRejectDrainDone(t, done, "drain did not stop promptly after context cancellation without read deadline support")
		requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "open packet connection to 1.1.1.1:443")
		require.True(t, packetConn.isClosed())
		require.Len(t, testLogger.debugMessages(), 1)
		require.Empty(t, testLogger.errorMessages())
	})
	t.Run("manager_close", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, time.Hour)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		packetConn := newNoDeadlineConn()
		closed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			manager.NewPacketConnection(t.Context(), &capturingPacketDialer{
				listenErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
			}, packetConn, rejectedPacketConnectionContext(false), func(err error) {
				closed <- err
			})
			close(done)
		}()
		waitRejectDrainBlocked(t, packetConn.blockingRejectPacketConn, 0)
		managerClosed := make(chan struct{})
		go func() {
			_ = manager.Close()
			close(managerClosed)
		}()
		select {
		case <-managerClosed:
		case <-time.After(2 * time.Second):
			_ = packetConn.Close()
			t.Fatal("ConnectionManager.Close did not return promptly without read deadline support")
		}
		waitRejectDrainDone(t, done, "rejected packet connection did not finish after manager close without read deadline support")
		requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "listen packet connection using ")
		require.True(t, packetConn.isClosed())
		require.Len(t, testLogger.debugMessages(), 1)
		require.Empty(t, testLogger.errorMessages())
	})
	t.Run("idle_timeout", func(t *testing.T) {
		shortenPacketRejectDrainTimeout(t, 20*time.Millisecond)
		testLogger := newPacketRejectTestLogger()
		manager := NewConnectionManager(testLogger)
		packetConn := newNoDeadlineConn()
		t.Cleanup(func() {
			_ = packetConn.Close()
			_ = manager.Close()
		})
		closed := make(chan error, 1)
		done := make(chan struct{})
		go func() {
			manager.NewPacketConnection(t.Context(), &capturingConnDialer{
				dialErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
			}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
				closed <- err
			})
			close(done)
		}()
		waitRejectDrainBlocked(t, packetConn.blockingRejectPacketConn, 0)
		waitRejectDrainDone(t, done, "drain did not stop after the injectable drain timeout without read deadline support")
		requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "open packet connection to 1.1.1.1:443")
		require.True(t, packetConn.isClosed())
		require.Len(t, testLogger.debugMessages(), 1)
		require.Empty(t, testLogger.errorMessages())
	})
}

func TestNewPacketConnectionRejectedDrainStopsOnContextCancelWithNestedTimeoutWrapper(t *testing.T) {
	shortenPacketRejectDrainTimeout(t, time.Hour)
	testLogger := newPacketRejectTestLogger()
	manager := NewConnectionManager(testLogger)
	inner := newBlockingRejectPacketConnWithPackets(time.Second, []byte{1})
	t.Cleanup(func() {
		_ = inner.Close()
		_ = manager.Close()
	})
	innerParent, innerCancel := context.WithCancel(t.Context())
	defer innerCancel()
	_, packetConn := canceler.NewTimeoutPacketConn(innerParent, inner, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	closed := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		manager.NewPacketConnection(ctx, &capturingConnDialer{
			dialErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
		}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
			closed <- err
		})
		close(done)
	}()
	waitRejectDrainBlocked(t, inner, 1)
	select {
	case <-done:
		t.Fatal("drain finished before the context was canceled")
	default:
	}
	cancel()
	waitRejectDrainDone(t, done, "drain did not stop promptly after context cancellation with a nested timeout wrapper")
	requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "open packet connection to 1.1.1.1:443")
	require.True(t, inner.isClosed())
	require.Len(t, testLogger.debugMessages(), 1)
	require.Empty(t, testLogger.errorMessages())
}

func TestNewPacketConnectionRejectedDrainIdleTimeoutWithNestedTimeoutWrapper(t *testing.T) {
	shortenPacketRejectDrainTimeout(t, 20*time.Millisecond)
	testLogger := newPacketRejectTestLogger()
	manager := NewConnectionManager(testLogger)
	inner := newBlockingRejectPacketConnWithPackets(time.Second, []byte{1})
	t.Cleanup(func() {
		_ = inner.Close()
		_ = manager.Close()
	})
	innerParent, innerCancel := context.WithCancel(t.Context())
	defer innerCancel()
	_, packetConn := canceler.NewTimeoutPacketConn(innerParent, inner, time.Hour)
	closed := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		manager.NewPacketConnection(t.Context(), &capturingConnDialer{
			dialErr: E.Cause(adapter.ErrPacketConnectionRejected, "Xray Vision rejects UDP/443"),
		}, packetConn, rejectedPacketConnectionContext(true), func(err error) {
			closed <- err
		})
		close(done)
	}()
	waitRejectDrainBlocked(t, inner, 1)
	waitRejectDrainDone(t, done, "drain did not stop after the injectable drain timeout with a nested timeout wrapper")
	requireRejectedOnClose(t, closed, "Xray Vision rejects UDP/443", "open packet connection to 1.1.1.1:443")
	require.True(t, inner.isClosed())
	require.Len(t, testLogger.debugMessages(), 1)
	require.Empty(t, testLogger.errorMessages())
}
