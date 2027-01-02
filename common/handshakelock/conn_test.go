package handshakelock

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func requireLockable(t *testing.T, lock *sync.RWMutex) {
	t.Helper()
	require.Eventually(t, func() bool {
		if !lock.TryLock() {
			return false
		}
		lock.Unlock()
		return true
	}, 5*time.Second, time.Millisecond)
}

func TestConnReleasesLockWhileReading(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	var lock sync.RWMutex
	conn := New(server, &lock)
	defer conn.Release()
	require.False(t, lock.TryLock())

	read := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(conn, make([]byte, 4))
		read <- err
	}()
	requireLockable(t, &lock)
	_, err := client.Write([]byte("ping"))
	require.NoError(t, err)
	require.NoError(t, <-read)
	require.False(t, lock.TryLock(), "the handshake must own the lock again after reading")
	require.False(t, conn.ReaderReplaceable())

	ReleaseFromContext(ContextWithConn(context.Background(), conn))
	require.True(t, conn.ReaderReplaceable())
	requireLockable(t, &lock)
	conn.Release()
	requireLockable(t, &lock)
}

func TestConnReleaseDuringRead(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	var lock sync.RWMutex
	conn := New(server, &lock)
	read := make(chan struct{})
	go func() {
		_, _ = conn.Read(make([]byte, 1))
		close(read)
	}()
	requireLockable(t, &lock)
	conn.Release()
	client.Close()
	<-read
	requireLockable(t, &lock)
}
