//go:build linux

package tsubasa

import (
	"net"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

const serverBatchSize = 32

type serverBatchIO struct {
	conn *net.UDPConn
	p4   *ipv4.PacketConn
	p6   *ipv6.PacketConn
	isV6 bool
}

func newServerBatchIO(conn net.PacketConn) *serverBatchIO {
	uc, ok := conn.(*net.UDPConn)
	if !ok {
		return nil
	}
	b := &serverBatchIO{conn: uc}
	if ua, ok := uc.LocalAddr().(*net.UDPAddr); ok && ua != nil && ua.IP != nil && ua.IP.To4() == nil {
		b.isV6 = true
		b.p6 = ipv6.NewPacketConn(uc)
	} else {
		b.p4 = ipv4.NewPacketConn(uc)
	}
	return b
}

func (b *serverBatchIO) newReadMsgs() []ipv4.Message {
	msgs := make([]ipv4.Message, serverBatchSize)
	for i := range msgs {
		// The MTU is configurable up to the largest UDP payload, and the client
		// may use a larger one than this server.
		msgs[i].Buffers = [][]byte{make([]byte, 65535)}
	}
	return msgs
}

func (b *serverBatchIO) newWriteMsgs() []ipv4.Message {
	msgs := make([]ipv4.Message, serverBatchSize)
	for i := range msgs {
		msgs[i].Buffers = make([][]byte, 1)
	}
	return msgs
}

func (b *serverBatchIO) readBatch(msgs []ipv4.Message) (int, error) {
	if b.isV6 {
		return b.p6.ReadBatch(msgs, 0)
	}
	return b.p4.ReadBatch(msgs, 0)
}

func (b *serverBatchIO) writeBatch(msgs []ipv4.Message) (int, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	if b.isV6 {
		return b.p6.WriteBatch(msgs, 0)
	}
	return b.p4.WriteBatch(msgs, 0)
}
