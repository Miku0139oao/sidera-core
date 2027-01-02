package api

import (
	"net"
	"sync"
)

// connectionTracker closes connections that http.Server no longer knows about:
// HTTP/2 and WebSocket connections are hijacked, and would otherwise keep their
// handlers, and thereby the shutdown, waiting for the peer.
type connectionTracker struct {
	net.Listener
	access      sync.Mutex
	closed      bool
	connections map[*trackedConnection]struct{}
}

func newConnectionTracker(listener net.Listener) *connectionTracker {
	return &connectionTracker{
		Listener:    listener,
		connections: make(map[*trackedConnection]struct{}),
	}
}

func (t *connectionTracker) Accept() (net.Conn, error) {
	conn, err := t.Listener.Accept()
	if err != nil {
		return nil, err
	}
	tracked := &trackedConnection{Conn: conn, tracker: t}
	t.access.Lock()
	defer t.access.Unlock()
	if t.closed {
		_ = conn.Close()
		return nil, net.ErrClosed
	}
	t.connections[tracked] = struct{}{}
	return tracked, nil
}

func (t *connectionTracker) closeConnections() {
	t.access.Lock()
	t.closed = true
	connections := t.connections
	t.connections = make(map[*trackedConnection]struct{})
	t.access.Unlock()
	for conn := range connections {
		_ = conn.Conn.Close()
	}
}

type trackedConnection struct {
	net.Conn
	tracker *connectionTracker
}

func (c *trackedConnection) Close() error {
	c.tracker.access.Lock()
	delete(c.tracker.connections, c)
	c.tracker.access.Unlock()
	return c.Conn.Close()
}

func (c *trackedConnection) Upstream() any {
	return c.Conn
}
