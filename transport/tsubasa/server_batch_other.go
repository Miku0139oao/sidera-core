//go:build !linux

package tsubasa

import (
	"net"

	"golang.org/x/net/ipv4"
)

const serverBatchSize = 32

type serverBatchIO struct{}

func newServerBatchIO(_ net.PacketConn) *serverBatchIO { return nil }
func (*serverBatchIO) newReadMsgs() []ipv4.Message     { return nil }
func (*serverBatchIO) newWriteMsgs() []ipv4.Message    { return nil }
func (*serverBatchIO) readBatch(_ []ipv4.Message) (int, error) {
	return 0, nil
}

func (*serverBatchIO) writeBatch(_ []ipv4.Message) (int, error) {
	return 0, nil
}
