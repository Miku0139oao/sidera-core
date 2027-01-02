package v2raywebsocket

import (
	"net"
	"testing"
	"time"

	"github.com/sagernet/ws"
)

func TestWebsocketCloseDoesNotWaitForStalledPeer(t *testing.T) {
	rawConn, peer := net.Pipe()
	defer peer.Close()
	conn := NewConn(rawConn, nil, ws.StateServerSide)
	writeDone := make(chan error, 1)
	go func() {
		_, err := conn.Write(make([]byte, 1024))
		writeDone <- err
	}()
	// Read one byte, so the write is known to be in flight.
	if _, err := peer.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_ = conn.Close()
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Close took %v", elapsed)
	}
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("blocked write succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked write was not released")
	}
}
