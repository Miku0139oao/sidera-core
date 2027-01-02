package tsubasa

import (
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

func testPacketConn(t *testing.T) (*Client, *packetConn) {
	t.Helper()
	c := &Client{
		keys: &sessionKeys{datagrams: true}, budget: 1200,
		done: make(chan struct{}), wake: make(chan struct{}),
		out: make(chan outgoing, 1024), flows: make(map[uint64]*stream),
	}
	c.sender.init()
	t.Cleanup(c.Close)
	conn, err := c.ListenPacket()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return c, conn.(*packetConn)
}

func TestPacketConnDestinations(t *testing.T) {
	c, p := testPacketConn(t)
	a := netip.MustParseAddrPort("192.0.2.1:53")
	b := netip.MustParseAddrPort("[2001:db8::1]:53")
	for _, ap := range []netip.AddrPort{a, netip.MustParseAddrPort("[::ffff:192.0.2.1]:53"), b} {
		if n, err := p.WriteTo([]byte("abc"), net.UDPAddrFromAddrPort(ap)); err != nil || n != 3 {
			t.Fatalf("write to %v: n=%d err=%v", ap, n, err)
		}
	}
	if len(c.flows) != 2 || p.flows[a.String()] == nil || p.flows[b.String()] == nil {
		t.Fatal("expected one stream per normalized destination")
	}
	first := p.flows[a.String()]
	c.mu.Lock()
	c.deliver(streamFrame{kind: frameReset, id: first.id})
	c.deliver(streamFrame{kind: frameDatagram, id: p.flows[b.String()].id, data: []byte("reply")})
	c.mu.Unlock()
	if err := p.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.ReadFrom(nil); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expired read: %v", err)
	}
	if err := p.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	data, _, from, err := p.WaitReadFrom()
	if err != nil || string(data) != "reply" || from.String() != b.String() {
		t.Fatalf("read %q from %v: %v", data, from, err)
	}
	if _, err = p.WriteTo([]byte("retry"), net.UDPAddrFromAddrPort(a)); err != nil || p.flows[a.String()] == first {
		t.Fatalf("reopen reset destination: %v", err)
	}
	if err = p.Close(); err != nil || len(c.flows) != 0 || len(p.flows) != 0 {
		t.Fatalf("close left active streams: %v", err)
	}
}

type domainAddr string

func (a domainAddr) Network() string { return "udp" }
func (a domainAddr) String() string  { return string(a) }

func TestPacketConnDomainDestination(t *testing.T) {
	c, p := testPacketConn(t)
	if n, err := p.WriteTo([]byte("query"), domainAddr("example.org:5353")); err != nil || n != 5 {
		t.Fatalf("write to domain: n=%d err=%v", n, err)
	}
	s := p.flows["example.org:5353"]
	if s == nil {
		t.Fatal("missing domain flow")
	}
	var opened []byte
	for len(c.out) > 0 {
		out := <-c.out
		if out.frame[0] != 0x0f || len(out.frame) < 7 {
			t.Fatalf("unexpected frame %x", out.frame)
		}
		n := int(binary.BigEndian.Uint16(out.frame[1:]))
		pn, _, frames, _, err := parseStreamPacket(append([]byte(nil), out.frame[7:7+n]...))
		if err != nil || pn == 0 || len(frames) != 1 {
			t.Fatalf("bad stream packet: %v %+v", err, frames)
		}
		if frames[0].kind == frameOpen {
			opened = frames[0].data
		}
	}
	if string(opened) != "udp:example.org:5353" {
		t.Fatalf("opened %q", opened)
	}
	c.mu.Lock()
	c.deliver(streamFrame{kind: frameDatagram, id: s.id, data: []byte("answer")})
	c.mu.Unlock()
	if err := p.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	data, _, from, err := p.WaitReadFrom()
	if err != nil || string(data) != "answer" || from.String() != "example.org:5353" {
		t.Fatalf("read %q from %v: %v", data, from, err)
	}
}

func TestPacketConnSingPacketDestination(t *testing.T) {
	c, p := testPacketConn(t)
	destination := M.ParseSocksaddr("example.org:5353")
	writeBuffer := buf.NewPacket()
	if _, err := writeBuffer.Write([]byte("query")); err != nil {
		t.Fatal(err)
	}
	if err := p.WritePacket(writeBuffer, destination); err != nil {
		t.Fatalf("write packet: %v", err)
	}
	s := p.flows["example.org:5353"]
	if s == nil {
		t.Fatal("missing domain flow")
	}
	var opened []byte
	for len(c.out) > 0 {
		out := <-c.out
		if out.frame[0] != 0x0f || len(out.frame) < 7 {
			t.Fatalf("unexpected frame %x", out.frame)
		}
		n := int(binary.BigEndian.Uint16(out.frame[1:]))
		pn, _, frames, _, err := parseStreamPacket(append([]byte(nil), out.frame[7:7+n]...))
		if err != nil || pn == 0 || len(frames) != 1 {
			t.Fatalf("bad stream packet: %v %+v", err, frames)
		}
		if frames[0].kind == frameOpen {
			opened = frames[0].data
		}
	}
	if string(opened) != "udp:example.org:5353" {
		t.Fatalf("opened %q", opened)
	}
	c.mu.Lock()
	c.deliver(streamFrame{kind: frameDatagram, id: s.id, data: []byte("answer")})
	c.mu.Unlock()
	if err := p.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	readBuffer := buf.NewPacket()
	defer readBuffer.Release()
	from, err := p.ReadPacket(readBuffer)
	if err != nil || string(readBuffer.Bytes()) != "answer" || from.Fqdn != "example.org" || from.Port != 5353 {
		t.Fatalf("read %q from %v: %v", readBuffer.Bytes(), from, err)
	}
}

func TestPacketConnLimits(t *testing.T) {
	if _, err := (&Client{keys: &sessionKeys{}}).ListenPacket(); err == nil {
		t.Fatal("accepted session without datagram support")
	}
	c, p := testPacketConn(t)
	c.sender.window = sendWindow
	addr := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 53}
	if _, err := p.WriteTo(make([]byte, c.budget-63), addr); err != nil || len(p.flows) != 0 || len(c.out) != 0 {
		t.Fatal("oversized datagram should be dropped before opening a stream")
	}
	if err := p.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	for addr.Port = 1; addr.Port <= 256; addr.Port++ {
		if _, err := p.WriteTo([]byte("a"), addr); err != nil {
			t.Fatalf("destination %d: %v", addr.Port, err)
		}
	}
	if _, err := p.WriteTo([]byte("b"), addr); err == nil || len(c.flows) != 256 {
		t.Fatal("allowed too many destinations")
	}
}

func TestPacketConnBlockedWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		wake func(*packetConn) error
		want error
	}{
		{"close", (*packetConn).Close, net.ErrClosed},
		{"timeout", func(p *packetConn) error { return p.SetWriteDeadline(time.Now()) }, os.ErrDeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, p := testPacketConn(t)
			c.sender.window = 1 // Open 占满窗口，首个数据报必须等待。
			result := make(chan error, 1)
			go func() {
				_, err := p.WriteTo([]byte("a"), &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 53})
				result <- err
			}()
			select {
			case <-c.out:
			case <-time.After(time.Second):
				t.Fatal("missing Open")
			}
			if err := tc.wake(p); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if !errors.Is(err, tc.want) {
					t.Fatalf("blocked write: %v, want %v", err, tc.want)
				}
			case <-time.After(time.Second):
				t.Fatal("write did not wake")
			}
		})
	}
}
