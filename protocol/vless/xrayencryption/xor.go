// SPDX-License-Identifier: MPL-2.0
//
// Adapted from Xray-core proxy/vless/encryption/xor.go at commit
// 6e3322d219140a025285ded1114fe17a5edb74d8. Portions copyright the
// Xray-core contributors and are licensed under the Mozilla Public License 2.0.

package xrayencryption

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"net"
	"sync"

	"github.com/sagernet/sing/common/buf"
	N "github.com/sagernet/sing/common/network"

	"lukechampine.com/blake3"
)

func NewCTR(key, iv []byte) cipher.Stream {
	k := make([]byte, 32)
	blake3.DeriveKey(k, "VLESS", key)
	block, err := aes.NewCipher(k)
	if err != nil {
		panic(err)
	}
	return cipher.NewCTR(block, iv)
}

type XorConn struct {
	net.Conn
	CTR         cipher.Stream
	PeerCTR     cipher.Stream
	OutSkip     int
	OutHeader   []byte
	InSkip      int
	InHeader    []byte
	readAccess  sync.Mutex
	writeAccess sync.Mutex
}

var (
	_ net.Conn             = (*XorConn)(nil)
	_ N.WithUpstreamReader = (*XorConn)(nil)
	_ N.WithUpstreamWriter = (*XorConn)(nil)
)

func NewXorConn(conn net.Conn, ctr, peerCTR cipher.Stream, outSkip, inSkip int) *XorConn {
	return &XorConn{
		Conn:      conn,
		CTR:       ctr,
		PeerCTR:   peerCTR,
		OutSkip:   outSkip,
		OutHeader: make([]byte, 0, 5),
		InSkip:    inSkip,
		InHeader:  make([]byte, 0, 5),
	}
}

func (c *XorConn) UpstreamReader() any { return c.Conn }
func (c *XorConn) UpstreamWriter() any { return c.Conn }

func (c *XorConn) Write(b []byte) (int, error) {
	c.writeAccess.Lock()
	defer c.writeAccess.Unlock()
	if len(b) == 0 {
		return 0, nil
	}
	if c.CTR == nil {
		return 0, errors.New("xray encryption: missing outbound XOR stream")
	}

	var encoded []byte
	// A pooled Buffer itself has allocation/coordination overhead. Retain the
	// original path for tiny writes and for sizes the backing pool cannot reuse.
	if len(b) < 1024 || len(b) > buf.MaxPooledBufferSize {
		encoded = append([]byte(nil), b...)
	} else {
		scratch := buf.NewSize(len(b))
		defer func() {
			clear(scratch.Bytes())
			scratch.Release()
		}()
		encoded = scratch.Extend(len(b))
		copy(encoded, b)
	}
	for remaining := encoded; ; {
		if len(remaining) <= c.OutSkip {
			c.OutSkip -= len(remaining)
			break
		}
		remaining = remaining[c.OutSkip:]
		c.OutSkip = 0
		need := 5 - len(c.OutHeader)
		if len(remaining) < need {
			c.OutHeader = append(c.OutHeader, remaining...)
			c.CTR.XORKeyStream(remaining, remaining)
			break
		}
		skip, err := DecodeHeader(append(c.OutHeader, remaining[:need]...))
		if err != nil {
			return 0, err
		}
		c.OutSkip = skip
		c.OutHeader = c.OutHeader[:0]
		c.CTR.XORKeyStream(remaining[:need], remaining[:need])
		remaining = remaining[need:]
	}
	// The CTR keystream and OutSkip/OutHeader state have already been advanced
	// over the whole buffer, so a partial write cannot be resumed without
	// desynchronizing the stream. Report a fail-closed error with no progress
	// instead of a partial count that invites a retry.
	if err := writeFull(c.Conn, encoded); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *XorConn) Read(b []byte) (int, error) {
	c.readAccess.Lock()
	defer c.readAccess.Unlock()
	if len(b) == 0 {
		return 0, nil
	}
	n, err := c.Conn.Read(b)
	for remaining := b[:n]; len(remaining) > 0; {
		if len(remaining) <= c.InSkip {
			c.InSkip -= len(remaining)
			break
		}
		remaining = remaining[c.InSkip:]
		c.InSkip = 0
		if c.PeerCTR == nil {
			return 0, errors.New("xray encryption: missing inbound XOR stream")
		}
		need := 5 - len(c.InHeader)
		if len(remaining) < need {
			c.PeerCTR.XORKeyStream(remaining, remaining)
			c.InHeader = append(c.InHeader, remaining...)
			break
		}
		c.PeerCTR.XORKeyStream(remaining[:need], remaining[:need])
		skip, err := DecodeHeader(append(c.InHeader, remaining[:need]...))
		if err != nil {
			return 0, err
		}
		c.InSkip = skip
		c.InHeader = c.InHeader[:0]
		remaining = remaining[need:]
	}
	return n, err
}
