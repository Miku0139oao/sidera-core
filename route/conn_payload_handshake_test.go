package route

import (
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

type handshakeTestConn struct {
	net.Conn
	needHandshake bool
}

func (c *handshakeTestConn) NeedHandshakeForWrite() bool { return c.needHandshake }

type handshakeTestReadSignalConn struct {
	net.Conn
	readStarted chan struct{}
	readOnce    sync.Once
}

func (c *handshakeTestReadSignalConn) Read(p []byte) (int, error) {
	c.readOnce.Do(func() {
		close(c.readStarted)
	})
	return c.Conn.Read(p)
}

type handshakeTestRecordingConn struct {
	access  sync.Mutex
	writes  [][]byte
	reads   int
	readErr error
	closed  bool
}

func (c *handshakeTestRecordingConn) Read([]byte) (int, error) {
	c.access.Lock()
	c.reads++
	readErr := c.readErr
	c.access.Unlock()
	if readErr != nil {
		return 0, readErr
	}
	return 0, io.EOF
}

func (c *handshakeTestRecordingConn) Write(p []byte) (int, error) {
	c.access.Lock()
	c.writes = append(c.writes, append([]byte(nil), p...))
	c.access.Unlock()
	return len(p), nil
}

func (c *handshakeTestRecordingConn) Close() error {
	c.access.Lock()
	c.closed = true
	c.access.Unlock()
	return nil
}

func (c *handshakeTestRecordingConn) LocalAddr() net.Addr              { return nil }
func (c *handshakeTestRecordingConn) RemoteAddr() net.Addr             { return nil }
func (c *handshakeTestRecordingConn) SetDeadline(time.Time) error      { return nil }
func (c *handshakeTestRecordingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *handshakeTestRecordingConn) SetWriteDeadline(time.Time) error { return nil }

func (c *handshakeTestRecordingConn) writeCount() int {
	c.access.Lock()
	defer c.access.Unlock()
	return len(c.writes)
}

func (c *handshakeTestRecordingConn) writeSnapshot() [][]byte {
	c.access.Lock()
	defer c.access.Unlock()
	writes := make([][]byte, len(c.writes))
	copy(writes, c.writes)
	return writes
}

func (c *handshakeTestRecordingConn) readCount() int {
	c.access.Lock()
	defer c.access.Unlock()
	return c.reads
}

type kickWriteHandshakeResult struct {
	closed    bool
	sourceEOF bool
}

func TestKickWriteHandshakeWaitsForClientPayload(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(log.NewNOPFactory().NewLogger("connection-test"))
	// A loaded runner must not expire the read deadline before the peer writes.
	manager.readPayloadTimeout = 30 * time.Second
	clientPeer, clientConn := net.Pipe()
	defer clientConn.Close()
	clientSource := &handshakeTestReadSignalConn{Conn: clientConn, readStarted: make(chan struct{})}
	destinationRecorder := &handshakeTestRecordingConn{}
	destination := &handshakeTestConn{Conn: destinationRecorder, needHandshake: true}
	var done atomic.Bool
	resultCh := make(chan kickWriteHandshakeResult, 1)
	go func() {
		closed, sourceEOF := manager.kickWriteHandshake(t.Context(), clientSource, destination, true, false, &done, nil)
		resultCh <- kickWriteHandshakeResult{closed: closed, sourceEOF: sourceEOF}
	}()
	select {
	case <-clientSource.readStarted:
	case <-time.After(time.Second):
		t.Fatal("kickWriteHandshake did not wait for the client payload")
	}
	require.Zero(t, destinationRecorder.writeCount())
	select {
	case result := <-resultCh:
		t.Fatalf("kickWriteHandshake returned before payload: %+v", result)
	default:
	}
	_, err := clientPeer.Write([]byte("hello"))
	require.NoError(t, err)
	select {
	case result := <-resultCh:
		require.False(t, result.closed)
		require.False(t, result.sourceEOF)
	case <-time.After(time.Second):
		t.Fatal("kickWriteHandshake did not return after client payload")
	}
	writes := destinationRecorder.writeSnapshot()
	require.Len(t, writes, 1)
	require.Equal(t, []byte("hello"), writes[0])
	require.False(t, done.Load())

	state := &connectionRelayState{}
	copyDone := make(chan struct{})
	go func() {
		manager.connectionCopy(t.Context(), clientConn, destination, false, state)
		close(copyDone)
	}()
	_, err = clientPeer.Write([]byte("world"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return destinationRecorder.writeCount() == 2
	}, time.Second, time.Millisecond)
	writes = destinationRecorder.writeSnapshot()
	require.Equal(t, []byte("world"), writes[1])
	clientPeer.Close()
	select {
	case <-copyDone:
	case <-time.After(time.Second):
		t.Fatal("connectionCopy did not finish after client EOF")
	}
}

func TestKickWriteHandshakeServerFirstKicksWithoutReadingSource(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(log.NewNOPFactory().NewLogger("connection-test"))
	source := &handshakeTestRecordingConn{readErr: io.ErrUnexpectedEOF}
	destinationRecorder := &handshakeTestRecordingConn{}
	destination := &handshakeTestConn{Conn: destinationRecorder, needHandshake: true}
	var done atomic.Bool
	closed, sourceEOF := manager.kickWriteHandshake(t.Context(), source, destination, false, false, &done, func(error) {
		t.Error("onClose should not be called")
	})
	require.False(t, closed)
	require.False(t, sourceEOF)
	require.Zero(t, source.readCount())
	require.False(t, done.Load())
	writes := destinationRecorder.writeSnapshot()
	require.Len(t, writes, 1)
	require.Empty(t, writes[0])
}

func TestKickWriteHandshakeSkipsNonEarlyDestination(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(log.NewNOPFactory().NewLogger("connection-test"))
	source := &handshakeTestRecordingConn{readErr: io.ErrUnexpectedEOF}
	destinationRecorder := &handshakeTestRecordingConn{}
	destination := &handshakeTestConn{Conn: destinationRecorder, needHandshake: false}
	var done atomic.Bool
	closed, sourceEOF := manager.kickWriteHandshake(t.Context(), source, destination, true, false, &done, func(error) {
		t.Error("onClose should not be called")
	})
	require.False(t, closed)
	require.False(t, sourceEOF)
	require.Zero(t, source.readCount())
	require.Zero(t, destinationRecorder.writeCount())
	require.False(t, done.Load())
}

func TestConnectionManagerImmediateEOFClientFinishesRelay(t *testing.T) {
	t.Parallel()
	manager := NewConnectionManager(log.NewNOPFactory().NewLogger("connection-test"))
	clientPeer, incoming := net.Pipe()
	require.NoError(t, clientPeer.Close())
	remoteConn, backend := net.Pipe()
	defer backend.Close()
	earlyRemote := &handshakeTestConn{Conn: remoteConn, needHandshake: true}
	var onCloseCount atomic.Int32
	closed := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		manager.NewConnection(t.Context(), &staticConnDialer{conn: earlyRemote}, incoming, adapter.InboundContext{
			Destination: M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443},
		}, func(err error) {
			onCloseCount.Add(1)
			select {
			case closed <- err:
			default:
			}
		})
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("NewConnection did not return after immediate client EOF")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- manager.Close() }()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("ConnectionManager.Close hung after immediate client EOF")
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("onClose was not invoked for immediate EOF relay")
	}
	require.EqualValues(t, 1, onCloseCount.Load())
}
