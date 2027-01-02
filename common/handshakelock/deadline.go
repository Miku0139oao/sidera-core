package handshakelock

import (
	"context"
	"net"
	"sync"
	"time"
)

type deadlineContextKey struct{}

type handshakeDeadline struct {
	conn net.Conn
	once sync.Once
}

// ContextWithReadDeadline limits the time a peer may take to complete the
// handshake on conn. Call ClearReadDeadline once the user is authenticated.
func ContextWithReadDeadline(ctx context.Context, conn net.Conn, timeout time.Duration) (context.Context, error) {
	err := conn.SetReadDeadline(time.Now().Add(timeout))
	return context.WithValue(ctx, deadlineContextKey{}, &handshakeDeadline{conn: conn}), err
}

// ClearReadDeadline removes the deadline from the connection the handshake was
// made on. The connection given to a handler may be a different one: packet
// connections wrap it, and the streams of a multiplexed session only share it.
func ClearReadDeadline(ctx context.Context) {
	deadline, loaded := ctx.Value(deadlineContextKey{}).(*handshakeDeadline)
	if loaded {
		deadline.once.Do(func() {
			_ = deadline.conn.SetReadDeadline(time.Time{})
		})
	}
}
