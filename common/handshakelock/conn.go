// Package handshakelock lets protocol services whose user tables are not safe
// for concurrent updates share a read lock with their handshakes, without
// letting a slow or long-lived client hold that lock.
package handshakelock

import (
	"context"
	"net"
	"sync"
)

type contextKey struct{}

// Conn holds a read lock on behalf of a protocol handshake. The lock is given
// up while the handshake waits for the network, and for good once Release is
// called. A handshake therefore only blocks an update while it is actually
// running, never while the peer is idle.
type Conn struct {
	net.Conn
	lock     *sync.RWMutex
	access   sync.Mutex
	waiting  int
	released bool
}

// New acquires the read lock. The caller must call Release.
func New(conn net.Conn, lock *sync.RWMutex) *Conn {
	lock.RLock()
	return &Conn{Conn: conn, lock: lock}
}

// ContextWithConn lets handlers called by the protocol service find the Conn.
func ContextWithConn(ctx context.Context, conn *Conn) context.Context {
	return context.WithValue(ctx, contextKey{}, conn)
}

// ReleaseFromContext releases the Conn stored in the context, if there is one.
func ReleaseFromContext(ctx context.Context) {
	if conn, loaded := ctx.Value(contextKey{}).(*Conn); loaded {
		conn.Release()
	}
}

// Release gives up the read lock. It may be called more than once.
func (c *Conn) Release() {
	c.access.Lock()
	defer c.access.Unlock()
	if c.released {
		return
	}
	c.released = true
	if c.waiting == 0 {
		c.lock.RUnlock()
	}
}

func (c *Conn) Read(p []byte) (int, error) {
	if !c.suspend() {
		return c.Conn.Read(p)
	}
	defer c.resume()
	return c.Conn.Read(p)
}

func (c *Conn) Write(p []byte) (int, error) {
	if !c.suspend() {
		return c.Conn.Write(p)
	}
	defer c.resume()
	return c.Conn.Write(p)
}

func (c *Conn) suspend() bool {
	c.access.Lock()
	defer c.access.Unlock()
	if c.released {
		return false
	}
	if c.waiting == 0 {
		c.lock.RUnlock()
	}
	c.waiting++
	return true
}

func (c *Conn) resume() {
	c.access.Lock()
	defer c.access.Unlock()
	c.waiting--
	if c.waiting == 0 && !c.released {
		c.lock.RLock()
	}
}

func (c *Conn) isReleased() bool {
	c.access.Lock()
	defer c.access.Unlock()
	return c.released
}

func (c *Conn) Upstream() any {
	return c.Conn
}

// ReaderReplaceable allows direct copies once the lock is no longer involved.
func (c *Conn) ReaderReplaceable() bool {
	return c.isReleased()
}

// WriterReplaceable allows direct copies once the lock is no longer involved.
func (c *Conn) WriterReplaceable() bool {
	return c.isReleased()
}
