package tsubasa

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"strconv"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/pipe"
)

var _ N.NetPacketConn = (*packetConn)(nil)

type datagram struct {
	data []byte
	from net.Addr
}

// Tsubasa opens one stream for each UDP destination. A packet connection may
// serve several destinations, so the flows are kept per canonical target.
type packetConn struct {
	client *Client
	done   chan struct{}
	input  chan datagram
	flows  map[string]*stream

	readDeadline  pipe.Deadline
	writeDeadline pipe.Deadline
}

// packetDestination canonicalizes a UDP destination into the stream target and
// the address echoed back by ReadFrom. IP destinations are normalized to
// netip.AddrPort so that [::ffff:192.0.2.1]:53 and 192.0.2.1:53 share a flow;
// domain names are left for the server to resolve.
func packetDestination(addr net.Addr) (target string, from net.Addr, err error) {
	if addr == nil {
		return "", nil, net.InvalidAddrError("tsubasa: missing UDP destination")
	}
	if udpAddr, ok := addr.(*net.UDPAddr); ok {
		if udpAddr == nil || udpAddr.Port <= 0 || udpAddr.Port > 65535 {
			return "", nil, net.InvalidAddrError("tsubasa: invalid UDP port")
		}
	}
	host, portString, splitErr := net.SplitHostPort(addr.String())
	if splitErr != nil || host == "" {
		return "", nil, net.InvalidAddrError("tsubasa: invalid UDP destination")
	}
	port, parseErr := strconv.ParseUint(portString, 10, 16)
	if parseErr != nil || port == 0 {
		return "", nil, net.InvalidAddrError("tsubasa: invalid UDP port")
	}
	if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
		ap := netip.AddrPortFrom(ip.Unmap(), uint16(port))
		return ap.String(), net.UDPAddrFromAddrPort(ap), nil
	}
	return net.JoinHostPort(host, strconv.FormatUint(port, 10)), addr, nil
}

func (c *Client) ListenPacket() (net.PacketConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	if c.keys == nil || !c.keys.datagrams {
		return nil, errors.New("tsubasa: server does not support UDP datagrams")
	}
	return &packetConn{
		client:        c,
		done:          make(chan struct{}),
		input:         make(chan datagram, 64),
		flows:         make(map[string]*stream),
		readDeadline:  pipe.MakeDeadline(),
		writeDeadline: pipe.MakeDeadline(),
	}, nil
}

func (p *packetConn) checkLocked(timeout <-chan struct{}) error {
	if p.client.err != nil {
		return p.client.err
	}
	select {
	case <-p.done:
		return net.ErrClosed
	case <-timeout:
		return os.ErrDeadlineExceeded
	default:
		return nil
	}
}

func (p *packetConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	target, from, err := packetDestination(addr)
	if err != nil {
		return 0, err
	}

	c := p.client
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		timeout := p.writeDeadline.Wait()
		if err := p.checkLocked(timeout); err != nil {
			return 0, err
		}
		if len(b) > c.budget-64 {
			// Dropped like on any path with a smaller MTU. An error would make
			// the router close the connection.
			return len(b), nil
		}
		s := p.flows[target]
		// Each stream occupies a remote socket, so one packet connection may
		// reach only a bounded number of destinations at once.
		if s == nil && len(p.flows) >= 256 {
			return 0, errors.New("tsubasa: too many UDP destinations")
		}
		if c.blocked() {
			if err := c.wait(timeout); err != nil {
				return 0, err
			}
			// The session lock was released while waiting; the stream may have
			// been retired by the peer in the meantime.
			continue
		}
		created := s == nil
		if created {
			s, err = c.openLocked("udp:" + target)
			if err != nil {
				return 0, err
			}
			s.udp, s.dst, s.udpKey = p, from, target
			p.flows[target] = s
			if c.blocked() {
				continue
			}
		}
		if err := c.send(streamFrame{kind: frameDatagram, id: s.id, data: b}); err != nil {
			if created {
				_ = s.closeLocked()
			}
			return 0, err
		}
		return len(b), nil
	}
}

func (p *packetConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	c := p.client
	c.mu.Lock()
	timeout := p.readDeadline.Wait()
	err := p.checkLocked(timeout)
	c.mu.Unlock()
	if err != nil {
		return nil, nil, nil, err
	}
	select {
	case <-c.done:
		return nil, nil, nil, net.ErrClosed
	case <-p.done:
		return nil, nil, nil, net.ErrClosed
	case <-timeout:
		return nil, nil, nil, os.ErrDeadlineExceeded
	case d := <-p.input:
		return d.data, nil, d.from, nil
	}
}

// ReadPacket and WritePacket implement sing's packet connection so that a
// destination domain reaches the server unresolved instead of being flattened
// to an empty IP address by the UDPAddr adapter.
func (p *packetConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	data, _, from, err := p.WaitReadFrom()
	if err != nil {
		return M.Socksaddr{}, err
	}
	n := copy(buffer.FreeBytes(), data)
	buffer.Truncate(n)
	return M.SocksaddrFromNet(from).Unwrap(), nil
}

func (p *packetConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	_, err := p.WriteTo(buffer.Bytes(), destination)
	return err
}

func (p *packetConn) ReadFrom(b []byte) (int, net.Addr, error) {
	data, _, addr, err := p.WaitReadFrom()
	return copy(b, data), addr, err
}

func (p *packetConn) Close() error {
	c := p.client
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-p.done:
		return nil
	default:
		close(p.done)
	}
	p.readDeadline.Set(time.Time{})
	p.writeDeadline.Set(time.Time{})
	c.notify() // A write that has not opened its stream yet may be waiting.
	for _, s := range p.flows {
		_ = s.closeLocked()
	}
	return nil
}

func (p *packetConn) LocalAddr() net.Addr {
	c := p.client
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.paths) == 0 {
		return &net.UDPAddr{}
	}
	return c.paths[0].LocalAddr()
}

func (p *packetConn) setDeadline(t time.Time, deadlines ...*pipe.Deadline) error {
	p.client.mu.Lock()
	defer p.client.mu.Unlock()
	if err := p.checkLocked(nil); err != nil {
		return err
	}
	for _, d := range deadlines {
		d.Set(t)
	}
	return nil
}

func (p *packetConn) SetDeadline(t time.Time) error {
	return p.setDeadline(t, &p.readDeadline, &p.writeDeadline)
}

func (p *packetConn) SetReadDeadline(t time.Time) error {
	return p.setDeadline(t, &p.readDeadline)
}

func (p *packetConn) SetWriteDeadline(t time.Time) error {
	return p.setDeadline(t, &p.writeDeadline)
}
