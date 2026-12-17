package interrupt

import (
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type recordingPacketConn struct {
	written []M.Socksaddr
	closed  bool
}

func (c *recordingPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, nil
}

func (c *recordingPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	c.written = append(c.written, destination)
	return nil
}

func (c *recordingPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	return 0, nil, nil
}

func (c *recordingPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	return len(p), nil
}

func (c *recordingPacketConn) Close() error {
	c.closed = true
	return nil
}

func (c *recordingPacketConn) LocalAddr() net.Addr                { return nil }
func (c *recordingPacketConn) SetDeadline(t time.Time) error      { return nil }
func (c *recordingPacketConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *recordingPacketConn) SetWriteDeadline(t time.Time) error { return nil }

type recordingConn struct {
	net.Conn
	closed bool
}

func (c *recordingConn) Close() error {
	c.closed = true
	return nil
}

type minimalPacketConn struct {
	written []M.Socksaddr
	closed  bool
}

func (c *minimalPacketConn) ReadPacket(*buf.Buffer) (M.Socksaddr, error) {
	return M.Socksaddr{}, nil
}

func (c *minimalPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	c.written = append(c.written, destination)
	return nil
}

func (c *minimalPacketConn) Close() error {
	c.closed = true
	return nil
}

func (c *minimalPacketConn) LocalAddr() net.Addr              { return nil }
func (c *minimalPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *minimalPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *minimalPacketConn) SetWriteDeadline(time.Time) error { return nil }

func TestGroupPacketConnPreservesDomainDestination(t *testing.T) {
	group := NewGroup()
	raw := &recordingPacketConn{}
	conn := group.NewPacketConn(raw, false)
	netPacketConn, ok := conn.(N.NetPacketConn)
	require.True(t, ok, "group packet conn must implement N.NetPacketConn")
	destination := M.Socksaddr{Fqdn: "example.com", Port: 443}
	buffer := buf.NewPacket()
	err := netPacketConn.WritePacket(buffer, destination)
	buffer.Release()
	require.NoError(t, err)
	require.Len(t, raw.written, 1)
	require.Equal(t, destination, raw.written[0])
	group.Interrupt(false)
	require.True(t, raw.closed)
}

func TestGroupWrapPacketConnAdaptsMinimalPacketConn(t *testing.T) {
	group := NewGroup()
	raw := &minimalPacketConn{}
	conn := group.WrapPacketConn(raw, true)
	destination := M.Socksaddr{Fqdn: "example.com", Port: 443}
	buffer := buf.NewPacket()
	err := conn.WritePacket(buffer, destination)
	buffer.Release()
	require.NoError(t, err)
	require.Equal(t, []M.Socksaddr{destination}, raw.written)
	group.Interrupt(false)
	require.False(t, raw.closed)
	group.Interrupt(true)
	require.True(t, raw.closed)
}

func TestGroupInterruptClosesConnections(t *testing.T) {
	group := NewGroup()
	internalConn := &recordingConn{}
	externalConn := &recordingConn{}
	internalPacketConn := &recordingPacketConn{}
	externalPacketConn := &recordingPacketConn{}
	group.NewConn(internalConn, false)
	group.NewConn(externalConn, true)
	group.NewPacketConn(internalPacketConn, false)
	group.NewPacketConn(externalPacketConn, true)
	group.Interrupt(false)
	require.True(t, internalConn.closed)
	require.False(t, externalConn.closed)
	require.True(t, internalPacketConn.closed)
	require.False(t, externalPacketConn.closed)
	group.Interrupt(true)
	require.True(t, externalConn.closed)
	require.True(t, externalPacketConn.closed)
}
