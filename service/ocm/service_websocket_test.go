package ocm

import (
	"bytes"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/ws"
)

type readDeadlineRecordingConn struct {
	net.Conn
	deadline time.Time
	calls    int
}

func (c *readDeadlineRecordingConn) SetReadDeadline(deadline time.Time) error {
	c.deadline = deadline
	c.calls++
	return nil
}

func TestExtendWebSocketIdleDeadlinesRefreshesBothDirections(t *testing.T) {
	clientConn := &readDeadlineRecordingConn{}
	upstreamConn := &readDeadlineRecordingConn{}

	before := time.Now()
	extendWebSocketIdleDeadlines(clientConn, upstreamConn)
	after := time.Now()

	earliest := before.Add(webSocketIdleTimeout)
	latest := after.Add(webSocketIdleTimeout)
	for name, conn := range map[string]*readDeadlineRecordingConn{
		"client":   clientConn,
		"upstream": upstreamConn,
	} {
		if conn.calls != 1 {
			t.Fatalf("%s read deadline set %d times, want 1", name, conn.calls)
		}
		if conn.deadline.Before(earliest) || conn.deadline.After(latest) {
			t.Fatalf("%s read deadline %v outside [%v, %v]", name, conn.deadline, earliest, latest)
		}
	}
}

// splitRecorder fails the test when writes of two frames interleave: it
// yields between writes so that an unserialized writer would be caught.
type splitRecorder struct {
	access sync.Mutex
	buffer bytes.Buffer
}

func (r *splitRecorder) Write(content []byte) (int, error) {
	r.access.Lock()
	n, err := r.buffer.Write(content)
	r.access.Unlock()
	time.Sleep(time.Microsecond)
	return n, err
}

func TestWebSocketControlRepliesDoNotSplitMessages(t *testing.T) {
	const count = 200
	var pings bytes.Buffer
	for range count {
		if err := ws.WriteFrame(&pings, ws.MaskFrame(ws.NewPingFrame([]byte("ping")))); err != nil {
			t.Fatal(err)
		}
	}
	recorder := &splitRecorder{}
	writer := &webSocketFrameWriter{writer: recorder}
	var controlFrames int
	var waitGroup sync.WaitGroup
	waitGroup.Go(func() {
		_, _, _ = readBoundedWebSocketData(&pings, writer, ws.StateServerSide, func() { controlFrames++ })
	})
	message := bytes.Repeat([]byte("x"), 300)
	for range count {
		if err := writer.writeMessage(ws.StateServerSide, ws.OpText, message); err != nil {
			t.Fatal(err)
		}
	}
	waitGroup.Wait()
	if controlFrames != count {
		t.Fatalf("reported control frames = %d, want %d", controlFrames, count)
	}
	var messages, pongs int
	for recorder.buffer.Len() > 0 {
		frame, err := ws.ReadFrame(&recorder.buffer)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case frame.Header.OpCode == ws.OpText && bytes.Equal(frame.Payload, message):
			messages++
		case frame.Header.OpCode == ws.OpPong && string(frame.Payload) == "ping":
			pongs++
		default:
			t.Fatalf("corrupted frame: %+v", frame.Header)
		}
	}
	if messages != count || pongs != count {
		t.Fatalf("messages = %d, pongs = %d, want %d of each", messages, pongs, count)
	}
}
