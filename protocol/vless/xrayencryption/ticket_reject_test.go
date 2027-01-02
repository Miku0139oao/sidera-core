package xrayencryption

import (
	"bytes"
	"io"
	"testing"
	"time"
)

func TestRejectedTicketIsInvalidated(t *testing.T) {
	for _, xorMode := range []bool{false, true} {
		rawServer, rawClient := tcpPipe(t)
		key := bytes.Repeat([]byte{1}, 64)
		client := &ClientInstance{PfsKey: key, Expire: time.Now().Add(time.Hour)}
		conn := NewCommonConn(rawClient, true)
		if xorMode {
			conn.Conn = &XorConn{Conn: rawClient}
		}
		conn.Client = client
		conn.UnitedKey = append(append([]byte(nil), key...), 2)
		go func() {
			_, _ = rawServer.Write(bytes.Repeat([]byte{0xff}, 64))
			_, _ = io.Copy(io.Discard, rawServer)
		}()
		if xorMode {
			// XorConn passes the server random through before decoding headers.
			conn.Conn.(*XorConn).InSkip = 16
		}
		if _, err := conn.Read(make([]byte, 16)); err == nil {
			t.Fatal("noise was accepted")
		}
		if time.Now().Before(client.Expire) {
			t.Fatalf("rejected ticket is still valid (xor mode %v)", xorMode)
		}
	}
}
