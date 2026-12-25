package main

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"testing"
	"time"

	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"

	"github.com/stretchr/testify/require"
)

// The live tests below run against a tsubasa server (see
// transport/tsubasa/interop_test.go for the environment variables) and are
// skipped unless SIDERA_TSUBASA_INTEROP_SERVER names one.
func startTsubasaInstance(t *testing.T) {
	t.Helper()
	server := os.Getenv("SIDERA_TSUBASA_INTEROP_SERVER")
	if server == "" {
		t.Skip("SIDERA_TSUBASA_INTEROP_SERVER is not set")
	}
	host, portString, err := net.SplitHostPort(server)
	require.NoError(t, err)
	port, err := strconv.ParseUint(portString, 10, 16)
	require.NoError(t, err)
	startInstance(t, option.Options{
		Inbounds: []option.Inbound{
			{
				Type: C.TypeMixed,
				Tag:  "mixed-in",
				Options: &option.HTTPMixedInboundOptions{
					ListenOptions: option.ListenOptions{
						Listen:     common.Ptr(badoption.Addr(netip.IPv4Unspecified())),
						ListenPort: clientPort,
					},
				},
			},
		},
		Outbounds: []option.Outbound{
			{
				Type: C.TypeDirect,
			},
			{
				Type: C.TypeTsubasa,
				Tag:  "tsubasa-out",
				Options: &option.TsubasaOutboundOptions{
					ServerOptions: option.ServerOptions{
						Server:     host,
						ServerPort: uint16(port),
					},
					Password:   os.Getenv("SIDERA_TSUBASA_INTEROP_PASSWORD"),
					Paths:      2,
					FEC:        true,
					Obfs:       true,
					ObfsPrefix: "none",
				},
			},
		},
		Route: &option.RouteOptions{
			Rules: []option.Rule{
				{
					Type: C.RuleTypeDefault,
					DefaultOptions: option.DefaultRule{
						RawDefaultRule: option.RawDefaultRule{
							Inbound: []string{"mixed-in"},
						},
						RuleAction: option.RuleAction{
							Action: C.RuleActionTypeRoute,
							RouteOptions: option.RouteActionOptions{
								Outbound: "tsubasa-out",
							},
						},
					},
				},
			},
		},
	})
}

func tsubasaSocksClient() N.Dialer {
	return socks.NewClient(N.SystemDialer, M.ParseSocksaddrHostPort("127.0.0.1", clientPort), socks.Version5, "", "")
}

// TestTsubasaLive runs the box with a SOCKS inbound and a Tsubasa outbound
// against a live tsubasa server.
func TestTsubasaLive(t *testing.T) {
	startTsubasaInstance(t)
	dialer := tsubasaSocksClient()
	dialTCP := func() (net.Conn, error) {
		return dialer.DialContext(context.Background(), "tcp", M.ParseSocksaddrHostPort("127.0.0.1", testPort))
	}
	dialUDP := func() (net.PacketConn, error) {
		return dialer.ListenPacket(context.Background(), M.ParseSocksaddrHostPort("127.0.0.1", testPort))
	}
	require.NoError(t, testPingPongWithConn(t, testPort, dialTCP))
	require.NoError(t, testPingPongWithPacketConn(t, testPort, dialUDP))
	require.NoError(t, testLargeDataWithConn(t, testPort, dialTCP))
	// A 1500 byte payload exceeds the default 1452 byte tunnel MTU (and its
	// protocol overhead); use a payload that fits in one tunnel packet.
	require.NoError(t, testLargeDataWithPacketConnSize(t, testPort, 1200, dialUDP))
}

// TestTsubasaLiveUDPDomain checks that a domain UDP destination is carried
// through the box and answered. That the domain reaches the server unresolved
// is asserted by the packet connection unit tests in transport/tsubasa.
func TestTsubasaLiveUDPDomain(t *testing.T) {
	startTsubasaInstance(t)
	listener, err := listenPacket("udp", ":"+strconv.Itoa(int(testPort)))
	require.NoError(t, err)
	defer listener.Close()
	dialer := tsubasaSocksClient()
	packetConn, err := dialer.ListenPacket(context.Background(), M.ParseSocksaddrHostPort("localhost", testPort))
	require.NoError(t, err)
	defer packetConn.Close()
	require.NoError(t, packetConn.SetDeadline(time.Now().Add(10*time.Second)))
	echoed := make(chan error, 1)
	go func() {
		buffer := make([]byte, 1024)
		n, from, readErr := listener.ReadFrom(buffer)
		if readErr != nil {
			echoed <- readErr
			return
		}
		if string(buffer[:n]) != "ping" {
			echoed <- fmt.Errorf("unexpected request %q", buffer[:n])
			return
		}
		_, writeErr := listener.WriteTo([]byte("pong"), from)
		echoed <- writeErr
	}()
	_, err = packetConn.WriteTo([]byte("ping"), M.ParseSocksaddrHostPort("localhost", testPort))
	require.NoError(t, err)
	buffer := make([]byte, 1024)
	n, _, err := packetConn.ReadFrom(buffer)
	require.NoError(t, err)
	require.Equal(t, "pong", string(buffer[:n]))
	require.NoError(t, <-echoed)
}
