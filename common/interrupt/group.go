package interrupt

import (
	"io"
	"net"
	"sync"

	"github.com/sagernet/sing/common/bufio"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/x/list"
)

type Group struct {
	access      sync.Mutex
	connections list.List[*groupConnItem]
}

type groupConnItem struct {
	conn       io.Closer
	isExternal bool
}

func NewGroup() *Group {
	return &Group{}
}

func (g *Group) NewConn(conn net.Conn, isExternal bool) net.Conn {
	g.access.Lock()
	defer g.access.Unlock()
	item := g.connections.PushBack(&groupConnItem{conn, isExternal})
	return &Conn{Conn: conn, group: g, element: item}
}

func (g *Group) NewPacketConn(conn net.PacketConn, isExternal bool) net.PacketConn {
	return g.registerPacketConn(conn, isExternal)
}

// WrapPacketConn registers conn with the group and returns a tracked wrapper
// implementing N.PacketConn. Connections that do not implement net.PacketConn
// are adapted with bufio.NewNetPacketConn.
func (g *Group) WrapPacketConn(conn N.PacketConn, isExternal bool) N.PacketConn {
	netPacketConn, loaded := conn.(net.PacketConn)
	if !loaded {
		netPacketConn = bufio.NewNetPacketConn(conn)
	}
	return g.registerPacketConn(netPacketConn, isExternal)
}

func (g *Group) registerPacketConn(conn net.PacketConn, isExternal bool) *PacketConn {
	g.access.Lock()
	defer g.access.Unlock()
	item := g.connections.PushBack(&groupConnItem{conn, isExternal})
	return newPacketConn(g, conn, item)
}

func (g *Group) Interrupt(interruptExternalConnections bool) {
	g.access.Lock()
	defer g.access.Unlock()
	var toDelete []*list.Element[*groupConnItem]
	for element := g.connections.Front(); element != nil; element = element.Next() {
		if !element.Value.isExternal || interruptExternalConnections {
			element.Value.conn.Close()
			toDelete = append(toDelete, element)
		}
	}
	for _, element := range toDelete {
		g.connections.Remove(element)
	}
}
