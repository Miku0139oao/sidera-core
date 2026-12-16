package v2raygrpclite

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
)

func TestGunConnFrameRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte("frame"), 100)
	var wire bytes.Buffer
	writer := newGunConn(bytes.NewReader(nil), &wire, nil)
	written, err := writer.Write(payload)
	if err != nil {
		t.Fatal(err)
	}
	if written != len(payload) {
		t.Fatalf("written = %d, want %d", written, len(payload))
	}

	reader := newGunConn(bytes.NewReader(wire.Bytes()), io.Discard, nil)
	decoded := make([]byte, len(payload))
	if _, err := io.ReadFull(reader, decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, payload) {
		t.Fatal("decoded payload mismatch")
	}
}

func TestGunConnCloseWritePreservesResponseReader(t *testing.T) {
	var responseWire bytes.Buffer
	responseWriter := newGunConn(bytes.NewReader(nil), &responseWire, nil)
	if _, err := responseWriter.Write([]byte("response")); err != nil {
		t.Fatal(err)
	}
	requestReader, requestWriter := io.Pipe()
	conn := newGunConn(bytes.NewReader(responseWire.Bytes()), requestWriter, nil)
	requestDone := make(chan []byte, 1)
	go func() {
		request, _ := io.ReadAll(requestReader)
		requestDone <- request
	}()
	if _, err := conn.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if request := <-requestDone; len(request) == 0 {
		t.Fatal("request stream was empty")
	}
	response := make([]byte, len("response"))
	if _, err := io.ReadFull(conn, response); err != nil {
		t.Fatal(err)
	}
	if string(response) != "response" {
		t.Fatalf("response = %q", response)
	}
}

func TestGunConnSkipsEmptyFrames(t *testing.T) {
	var wire bytes.Buffer
	writer := newGunConn(bytes.NewReader(nil), &wire, nil)
	if _, err := writer.Write(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("payload")); err != nil {
		t.Fatal(err)
	}
	reader := newGunConn(bytes.NewReader(wire.Bytes()), io.Discard, nil)
	decoded := make([]byte, len("payload"))
	if _, err := io.ReadFull(reader, decoded); err != nil {
		t.Fatal(err)
	}
	if string(decoded) != "payload" {
		t.Fatalf("decoded = %q", decoded)
	}
}

func encodeGunFrames(t *testing.T, payloads ...[]byte) []byte {
	t.Helper()
	var wire bytes.Buffer
	writer := newGunConn(bytes.NewReader(nil), &wire, nil)
	for _, payload := range payloads {
		if _, err := writer.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	return wire.Bytes()
}

func TestGunConnSkipsZeroLengthMessages(t *testing.T) {
	dataFrame := encodeGunFrames(t, []byte("payload"))
	emptyHunkFrame := encodeGunFrames(t, nil)
	zeroLengthMessage := []byte{0, 0, 0, 0, 0}
	for _, testCase := range []struct {
		name string
		wire []byte
	}{
		{name: "single zero-length message", wire: bytes.Join([][]byte{zeroLengthMessage, dataFrame}, nil)},
		{name: "consecutive zero-length messages", wire: bytes.Join([][]byte{zeroLengthMessage, zeroLengthMessage, dataFrame}, nil)},
		{name: "empty Hunk frame and zero-length message", wire: bytes.Join([][]byte{emptyHunkFrame, zeroLengthMessage, dataFrame}, nil)},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			reader := newGunConn(bytes.NewReader(testCase.wire), io.Discard, nil)
			decoded := make([]byte, len("payload"))
			if _, err := io.ReadFull(reader, decoded); err != nil {
				t.Fatal(err)
			}
			if string(decoded) != "payload" {
				t.Fatalf("decoded = %q", decoded)
			}
		})
	}
}

func TestGunConnTrailingZeroLengthMessage(t *testing.T) {
	reader := newGunConn(bytes.NewReader([]byte{0, 0, 0, 0, 0}), io.Discard, nil)
	n, err := reader.Read(make([]byte, 1))
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("Read = %d, %v; want 0, io.EOF", n, err)
	}
}

func TestGunConnRejectsInvalidFrameLength(t *testing.T) {
	var wire bytes.Buffer
	wire.Write([]byte{0, 0, 0, 0, 1, 0x0A})
	wire.WriteByte(1)
	wire.WriteByte('x')
	reader := newGunConn(bytes.NewReader(wire.Bytes()), io.Discard, nil)
	if _, err := reader.Read(make([]byte, 1)); err == nil {
		t.Fatal("accepted an inconsistent gRPC frame length")
	}
}

func TestGunConnRejectsOversizedVarint(t *testing.T) {
	var wire bytes.Buffer
	wire.Write([]byte{0, 0xff, 0xff, 0xff, 0xff, 0x0A})
	var encoded [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(encoded[:], ^uint64(0))
	wire.Write(encoded[:n])
	reader := newGunConn(bytes.NewReader(wire.Bytes()), io.Discard, nil)
	if _, err := reader.Read(make([]byte, 1)); err == nil {
		t.Fatal("accepted an oversized gRPC frame")
	}
}

type shortGunWriter struct {
	access sync.Mutex
	wire   bytes.Buffer
	max    int
	zero   bool
}

func (w *shortGunWriter) Write(p []byte) (int, error) {
	w.access.Lock()
	defer w.access.Unlock()
	if w.zero {
		return 0, nil
	}
	if len(p) > w.max {
		p = p[:w.max]
	}
	return w.wire.Write(p)
}

func (w *shortGunWriter) Bytes() []byte {
	w.access.Lock()
	defer w.access.Unlock()
	return bytes.Clone(w.wire.Bytes())
}

type gunCloseSpyReader struct {
	closed atomic.Bool
}

func (r *gunCloseSpyReader) Read([]byte) (int, error) { return 0, io.EOF }
func (r *gunCloseSpyReader) Close() error {
	r.closed.Store(true)
	return nil
}

func ownedGunBuffer(payload []byte) *buf.Buffer {
	buffer := buf.NewSize(6 + binary.MaxVarintLen64 + len(payload))
	buffer.Resize(6+binary.MaxVarintLen64, len(payload))
	copy(buffer.Bytes(), payload)
	return buffer
}

func TestGunConnHandlesShortWritesAndBufferOwnership(t *testing.T) {
	writer := &shortGunWriter{max: 2}
	conn := newGunConn(bytes.NewReader(nil), writer, nil)
	if n, err := conn.Write([]byte("first")); err != nil || n != len("first") {
		t.Fatalf("Write = %d, %v", n, err)
	}
	buffer := ownedGunBuffer([]byte("second"))
	if err := conn.WriteBuffer(buffer); err != nil {
		t.Fatal(err)
	}
	if buffer.Cap() != 0 {
		t.Fatal("WriteBuffer did not release its buffer")
	}
	reader := newGunConn(bytes.NewReader(writer.Bytes()), io.Discard, nil)
	decoded := make([]byte, len("firstsecond"))
	if _, err := io.ReadFull(reader, decoded); err != nil {
		t.Fatal(err)
	}
	if string(decoded) != "firstsecond" {
		t.Fatalf("decoded = %q", decoded)
	}

	zeroWriter := &shortGunWriter{max: 1, zero: true}
	if _, err := newGunConn(bytes.NewReader(nil), zeroWriter, nil).Write([]byte("x")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("zero writer error = %v, want io.ErrShortWrite", err)
	}
}

func TestLateGunConnCloseBeforeSetup(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	pipeReader, pipeWriter := io.Pipe()
	defer pipeReader.Close()
	conn := newLateGunConn(pipeWriter, cancel)
	readResult := make(chan error, 1)
	go func() {
		_, err := conn.Read(make([]byte, 1))
		readResult <- err
	}()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-readResult:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Read error = %v, want net.ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Read remained blocked after Close")
	}
	if !errors.Is(context.Cause(ctx), net.ErrClosed) {
		t.Fatalf("context cause = %v, want net.ErrClosed", context.Cause(ctx))
	}
	lateReader := &gunCloseSpyReader{}
	conn.setup(lateReader, nil)
	if !lateReader.closed.Load() {
		t.Fatal("late response body was not closed")
	}
	buffer := ownedGunBuffer([]byte("payload"))
	if err := conn.WriteBuffer(buffer); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("WriteBuffer error = %v, want net.ErrClosed", err)
	}
	if buffer.Cap() != 0 {
		t.Fatal("closed WriteBuffer did not release ownership")
	}
}

func TestGunConnConcurrentReadWriteClose(t *testing.T) {
	var input bytes.Buffer
	encoder := newGunConn(bytes.NewReader(nil), &input, nil)
	for range 128 {
		if _, err := encoder.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	writer := &shortGunWriter{max: 3}
	conn := newGunConn(bytes.NewReader(input.Bytes()), writer, nil)
	start := make(chan struct{})
	var group sync.WaitGroup
	for range 4 {
		group.Add(2)
		go func() {
			defer group.Done()
			<-start
			for range 32 {
				_, _ = conn.Read(make([]byte, 1))
			}
		}()
		go func() {
			defer group.Done()
			<-start
			for range 32 {
				_, _ = conn.Write([]byte("x"))
			}
		}()
	}
	close(start)
	_ = conn.Close()
	group.Wait()
}
