package mixed

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/stretchr/testify/require"
)

type originCaptureRouter struct {
	adapter.Router
	packetMetadata chan adapter.InboundContext
}

func (r *originCaptureRouter) RoutePacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	r.packetMetadata <- metadata
}

func TestUDPAssociateSetsOriginDestination(t *testing.T) {
	portProbe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listenPort := uint16(portProbe.Addr().(*net.TCPAddr).Port)
	require.NoError(t, portProbe.Close())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	router := &originCaptureRouter{packetMetadata: make(chan adapter.InboundContext, 1)}
	inbound, err := NewInbound(ctx, router, logger.NOP(), "test", option.HTTPMixedInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:     common.Ptr(badoption.Addr(netip.MustParseAddr("127.0.0.1"))),
			ListenPort: listenPort,
		},
		Users: []auth.User{{Username: "user", Password: "password"}},
	})
	require.NoError(t, err)
	require.NoError(t, inbound.Start(adapter.StartStateStart))
	defer inbound.Close()

	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", listenPort))
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))

	// Method negotiation: only username/password authentication.
	_, err = conn.Write([]byte{0x05, 0x01, 0x02})
	require.NoError(t, err)
	authMethods := make([]byte, 2)
	_, err = io.ReadFull(conn, authMethods)
	require.NoError(t, err)
	require.Equal(t, []byte{0x05, 0x02}, authMethods)

	// Username/password authentication.
	authRequest := append([]byte{0x01, byte(len("user"))}, []byte("user")...)
	authRequest = append(authRequest, byte(len("password")))
	authRequest = append(authRequest, []byte("password")...)
	_, err = conn.Write(authRequest)
	require.NoError(t, err)
	authResponse := make([]byte, 2)
	_, err = io.ReadFull(conn, authResponse)
	require.NoError(t, err)
	require.Equal(t, []byte{0x01, 0x00}, authResponse)

	// UDP ASSOCIATE to 0.0.0.0:0.
	_, err = conn.Write([]byte{0x05, 0x03, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	require.NoError(t, err)
	responseHeader := make([]byte, 4)
	_, err = io.ReadFull(conn, responseHeader)
	require.NoError(t, err)
	require.Equal(t, []byte{0x05, 0x00, 0x00, 0x01}, responseHeader)
	var bindBytes [6]byte
	_, err = io.ReadFull(conn, bindBytes[:])
	require.NoError(t, err)
	bindAddr := netip.AddrFrom4([4]byte{bindBytes[0], bindBytes[1], bindBytes[2], bindBytes[3]})
	bindPort := binary.BigEndian.Uint16(bindBytes[4:])
	relayAddr := &net.UDPAddr{IP: net.IP(bindAddr.AsSlice()), Port: int(bindPort)}

	udpConn, err := net.DialUDP("udp", nil, relayAddr)
	require.NoError(t, err)
	defer udpConn.Close()
	domain := "example.com"
	datagram := []byte{0x00, 0x00, 0x00, 0x03, byte(len(domain))}
	datagram = append(datagram, []byte(domain)...)
	datagram = append(datagram, 0x01, 0xBB, 'p', 'i', 'n', 'g')
	_, err = udpConn.Write(datagram)
	require.NoError(t, err)

	select {
	case metadata := <-router.packetMetadata:
		require.Equal(t, "test", metadata.Inbound)
		require.Equal(t, "user", metadata.User)
		require.Equal(t, M.Socksaddr{Addr: bindAddr, Port: bindPort}, metadata.OriginDestination)
		require.Equal(t, M.Socksaddr{Fqdn: domain, Port: 443}, metadata.Destination)
	case <-time.After(5 * time.Second):
		t.Fatal("packet connection was not routed")
	}
}
