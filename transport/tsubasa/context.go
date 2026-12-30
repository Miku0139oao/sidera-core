package tsubasa

import (
	"context"
	"net"
)

func setupContextForConn(ctx context.Context, conn net.Conn) func(*error) {
	if ctx.Done() == nil {
		return func(*error) {}
	}
	stopc := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
		close(stopc)
	})
	return func(inputErr *error) {
		if !stop() {
			<-stopc
			if ctxErr := ctx.Err(); ctxErr != nil && inputErr != nil {
				*inputErr = ctxErr
			}
		}
	}
}
