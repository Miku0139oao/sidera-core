//go:build linux

package bridge

import (
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/sagernet/sing-tun"
	"golang.org/x/sys/unix"

	"github.com/stretchr/testify/require"
)

// The bridge batch read loop relies on sing-tun's read error classification:
// transient errno failures and oversized segmentation retry, while a closed
// device ends the loop.
func TestBridgeTUNReadErrorClassification(t *testing.T) {
	recoverable := []error{
		unix.EAGAIN,
		fmt.Errorf("read: %w", unix.EINTR),
		&os.SyscallError{Syscall: "read", Err: unix.ENOMEM},
		unix.ENOBUFS,
		tun.ErrTooManySegments,
	}
	for _, err := range recoverable {
		require.True(t, tun.IsRecoverableReadError(err), "%v", err)
	}
	require.False(t, tun.IsRecoverableReadError(os.ErrClosed))
	require.False(t, tun.IsRecoverableReadError(unix.EBADF))
	require.False(t, tun.IsRecoverableReadError(errors.Join(os.ErrClosed, unix.EBADF)))
}
