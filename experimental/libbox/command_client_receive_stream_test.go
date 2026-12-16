package libbox

import (
	"context"
	"testing"
	"time"
)

func newTestStreamSession(t *testing.T) *streamSession {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &streamSession{
		ctx:       ctx,
		cancel:    cancel,
		closeDone: make(chan struct{}),
	}
}

func TestReceiveStreamCloseFromTerminalCallback(t *testing.T) {
	session := newTestStreamSession(t)
	client := &CommandClient{}
	closed := make(chan struct{})
	client.receiveStream(session, func() func() {
		return func() {
			if err := session.Close(); err != nil {
				t.Errorf("close session: %v", err)
			}
			close(closed)
		}
	})
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("session close deadlocked in terminal callback")
	}
	select {
	case <-session.closeDone:
	default:
		t.Fatal("closeDone is not closed")
	}
}

func TestReceiveStreamUserCloseSkipsTerminalCallback(t *testing.T) {
	session := newTestStreamSession(t)
	client := &CommandClient{}
	release := make(chan struct{})
	callback := make(chan struct{}, 1)
	client.receiveStream(session, func() func() {
		<-release
		return func() {
			callback <- struct{}{}
		}
	})
	closed := make(chan struct{})
	go func() {
		_ = session.Close()
		close(closed)
	}()
	select {
	case <-session.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("user close did not cancel the session context")
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("user close deadlocked in receiveStream")
	}
	select {
	case <-callback:
		t.Fatal("terminal callback invoked after user close")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestReceiveStreamErrorCallbackAfterCloseDone(t *testing.T) {
	session := newTestStreamSession(t)
	client := &CommandClient{}
	called := make(chan string, 1)
	client.receiveStream(session, func() func() {
		return func() {
			select {
			case <-session.closeDone:
			default:
				called <- "terminal callback ran before closeDone was closed"
				return
			}
			if session.ctx.Err() == nil {
				called <- "terminal callback ran before session context was canceled"
				return
			}
			called <- ""
		}
	})
	select {
	case message := <-called:
		if message != "" {
			t.Fatal(message)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("terminal callback not invoked")
	}
}
