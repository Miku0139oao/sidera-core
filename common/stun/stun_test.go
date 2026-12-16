package stun

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

type plainUDPDialer struct{}

func (d *plainUDPDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, network, destination.String())
}

func (d *plainUDPDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return net.ListenPacket("udp", "127.0.0.1:0")
}

type natWrappedUDPDialer struct {
	origin netip.Addr
}

func (d *natWrappedUDPDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, network, destination.String())
}

func (d *natWrappedUDPDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return bufio.NewNATPacketConn(bufio.NewPacketConn(conn), M.SocksaddrFrom(d.origin, destination.Port), destination), nil
}

func buildMappedAddressValue(address netip.AddrPort) []byte {
	value := make([]byte, 8)
	value[1] = familyIPv4
	binary.BigEndian.PutUint16(value[2:4], address.Port())
	ip := address.Addr().Unmap().As4()
	copy(value[4:8], ip[:])
	return value
}

func buildBindingResponse(txID TransactionID, mappedAddr netip.AddrPort, otherAddr netip.AddrPort) []byte {
	mappedValue := buildMappedAddressValue(mappedAddr)
	otherValue := buildMappedAddressValue(otherAddr)
	body := make([]byte, 0, 8+len(mappedValue)+8+len(otherValue))
	body = binary.BigEndian.AppendUint16(body, attrMappedAddress)
	body = binary.BigEndian.AppendUint16(body, uint16(len(mappedValue)))
	body = append(body, mappedValue...)
	body = binary.BigEndian.AppendUint16(body, attrOtherAddress)
	body = binary.BigEndian.AppendUint16(body, uint16(len(otherValue)))
	body = append(body, otherValue...)
	header := make([]byte, headerSize)
	binary.BigEndian.PutUint16(header[0:2], bindingSuccessResponse)
	binary.BigEndian.PutUint16(header[2:4], uint16(len(body)))
	binary.BigEndian.PutUint32(header[4:8], magicCookie)
	copy(header[8:20], txID[:])
	return append(header, body...)
}

func startSTUNResponder(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	done := make(chan struct{})
	go func() {
		defer close(done)
		otherAddr := M.AddrPortFromNet(conn.LocalAddr())
		buffer := make([]byte, 1500)
		for {
			n, clientAddr, err := conn.ReadFromUDP(buffer)
			if err != nil {
				return
			}
			if n < headerSize || binary.BigEndian.Uint16(buffer[0:2]) != bindingRequest {
				continue
			}
			var txID TransactionID
			copy(txID[:], buffer[8:20])
			mappedAddr := M.AddrPortFromNet(clientAddr)
			_, _ = conn.WriteToUDP(buildBindingResponse(txID, mappedAddr, otherAddr), clientAddr)
		}
	}()
	t.Cleanup(func() {
		_ = conn.Close()
		<-done
	})
	return M.AddrPortFromNet(conn.LocalAddr()).String()
}

func TestRunWithIPLiteralServer(t *testing.T) {
	t.Parallel()
	server := startSTUNResponder(t)
	t.Run("with_dialer", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := Run(Options{
			Context: ctx,
			Server:  server,
			Dialer:  &plainUDPDialer{},
		})
		require.NoError(t, err)
		require.NotEmpty(t, result.ExternalAddr)
		require.True(t, result.NATTypeSupported)
	})
	t.Run("without_dialer", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := Run(Options{
			Context: ctx,
			Server:  server,
		})
		require.NoError(t, err)
		require.NotEmpty(t, result.ExternalAddr)
		require.True(t, result.NATTypeSupported)
	})
	t.Run("domain_with_nat_wrapper", func(t *testing.T) {
		t.Parallel()
		serverAddrPort := netip.MustParseAddrPort(server)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := Run(Options{
			Context: ctx,
			Server:  M.ParseSocksaddrHostPort("stun.example.com", serverAddrPort.Port()).String(),
			Dialer:  &natWrappedUDPDialer{origin: serverAddrPort.Addr()},
		})
		require.NoError(t, err)
		require.NotEmpty(t, result.ExternalAddr)
		require.True(t, result.NATTypeSupported)
	})
}

func TestResolveServerSocksaddrPreservesIPv6Zone(t *testing.T) {
	t.Parallel()
	resolved, err := resolveServerSocksaddr(M.ParseSocksaddr("[fe80::1%eth0]:3478"))
	require.NoError(t, err)
	require.Equal(t, "fe80::1%eth0", resolved.AddrString())
	require.Equal(t, uint16(3478), resolved.Port)
	require.Equal(t, "eth0", resolved.UDPAddr().Zone)
	require.Equal(t, "[fe80::1%eth0]:3478", resolved.String())
}
