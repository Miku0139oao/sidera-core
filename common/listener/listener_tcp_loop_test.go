package listener

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/logger"

	"github.com/stretchr/testify/require"
)

type fakeTCPListener struct {
	accept func() (net.Conn, error)
	closed atomic.Bool
}

func (l *fakeTCPListener) Accept() (net.Conn, error) {
	return l.accept()
}

func (l *fakeTCPListener) Close() error {
	l.closed.Store(true)
	return nil
}

func (l *fakeTCPListener) Addr() net.Addr {
	return &net.TCPAddr{}
}

type temporaryAcceptError struct{}

func (temporaryAcceptError) Error() string   { return "temporary accept failure" }
func (temporaryAcceptError) Timeout() bool   { return false }
func (temporaryAcceptError) Temporary() bool { return true }

func runTCPAcceptLoop(t *testing.T, fake *fakeTCPListener, l *Listener) {
	t.Helper()
	l.tcpListener = fake
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.loopTCPIn()
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("loopTCPIn did not return")
	}
}

func TestLoopTCPInStopsOnPersistentError(t *testing.T) {
	fake := &fakeTCPListener{accept: func() (net.Conn, error) {
		return nil, errors.New("boom")
	}}
	l := &Listener{logger: logger.NOP()}
	runTCPAcceptLoop(t, fake, l)
	require.True(t, fake.closed.Load(), "persistent accept errors must close the listener")
}

func TestLoopTCPInRetriesTemporaryErrorWithBackoff(t *testing.T) {
	var calls atomic.Int32
	fake := &fakeTCPListener{accept: func() (net.Conn, error) {
		if calls.Add(1) <= 2 {
			return nil, temporaryAcceptError{}
		}
		return nil, errors.New("boom")
	}}
	l := &Listener{logger: logger.NOP()}
	start := time.Now()
	runTCPAcceptLoop(t, fake, l)
	require.Equal(t, int32(3), calls.Load())
	require.GreaterOrEqual(t, time.Since(start), 15*time.Millisecond, "temporary errors retry with 5ms then 10ms backoff")
	require.True(t, fake.closed.Load())
}

func TestLoopTCPInStopsQuietlyOnShutdown(t *testing.T) {
	fake := &fakeTCPListener{accept: func() (net.Conn, error) {
		return nil, net.ErrClosed
	}}
	l := &Listener{logger: logger.NOP()}
	l.shutdown.Store(true)
	runTCPAcceptLoop(t, fake, l)
	require.False(t, fake.closed.Load(), "shutdown does not need to close an already closed listener")
}
