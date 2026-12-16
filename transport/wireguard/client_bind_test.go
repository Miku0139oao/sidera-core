package wireguard

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
	"github.com/sagernet/wireguard-go/conn"
)

type clientBindTestDialer struct {
	access       sync.Mutex
	listenPacket func(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error)
	dialContext  func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error)
	listenDests  []M.Socksaddr
	dialDests    []M.Socksaddr
}

var _ N.Dialer = (*clientBindTestDialer)(nil)

func (d *clientBindTestDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	d.access.Lock()
	d.listenDests = append(d.listenDests, destination)
	listenPacket := d.listenPacket
	d.access.Unlock()
	if listenPacket == nil {
		return nil, errors.New("unexpected ListenPacket call")
	}
	return listenPacket(ctx, destination)
}

func (d *clientBindTestDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	d.access.Lock()
	d.dialDests = append(d.dialDests, destination)
	dialContext := d.dialContext
	d.access.Unlock()
	if dialContext == nil {
		return nil, errors.New("unexpected DialContext call")
	}
	return dialContext(ctx, network, destination)
}

func (d *clientBindTestDialer) destinations() (listenDests []M.Socksaddr, dialDests []M.Socksaddr) {
	d.access.Lock()
	defer d.access.Unlock()
	return append([]M.Socksaddr(nil), d.listenDests...), append([]M.Socksaddr(nil), d.dialDests...)
}

type clientBindReceiveResult struct {
	count  int
	sizes  []int
	remote netip.AddrPort
	err    error
}

func callClientBindReceive(bind *ClientBind, receive conn.ReceiveFunc) clientBindReceiveResult {
	packets := [][]byte{make([]byte, 2048)}
	sizes := make([]int, 1)
	eps := make([]conn.Endpoint, 1)
	count, err := receive(packets, sizes, eps)
	result := clientBindReceiveResult{count: count, sizes: sizes, err: err}
	if eps[0] != nil {
		result.remote = netip.AddrPort(eps[0].(remoteEndpoint))
	}
	return result
}

func TestClientBindReceiveReconnectsWhilePaused(t *testing.T) {
	ctx := pause.WithDefaultManager(context.Background())
	service.FromContext[pause.Manager](ctx).DevicePause()
	localConn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer localConn.Close()
	var listenAccess sync.Mutex
	listenCalls := 0
	dialer := &clientBindTestDialer{
		listenPacket: func(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
			listenAccess.Lock()
			listenCalls++
			call := listenCalls
			listenAccess.Unlock()
			if call == 1 {
				return nil, errors.New("detour dial failed")
			}
			return localConn, nil
		},
	}
	bind := NewClientBind(ctx, logger.NOP(), dialer, M.Socksaddr{Addr: netip.IPv4Unspecified()}, [3]uint8{})
	receiveFunctions, _, err := bind.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	receive := receiveFunctions[0]
	resultChannel := make(chan clientBindReceiveResult, 1)
	go func() {
		resultChannel <- callClientBindReceive(bind, receive)
	}()
	select {
	case result := <-resultChannel:
		if result.err != nil {
			t.Fatalf("unexpected error after failed connect: %v", result.err)
		}
		if result.count != 0 {
			t.Fatalf("expected no packets after failed connect, got %d", result.count)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receive blocked after a failed connect while the device is paused")
	}
	go func() {
		resultChannel <- callClientBindReceive(bind, receive)
	}()
	clientConn, err := net.DialUDP("udp4", nil, localConn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.Close()
	_, err = clientConn.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-resultChannel:
		if result.err != nil {
			t.Fatalf("unexpected receive error: %v", result.err)
		}
		if result.count != 1 {
			t.Fatalf("expected 1 packet, got %d", result.count)
		}
		if result.sizes[0] != 8 {
			t.Fatalf("expected 8 bytes, got %d", result.sizes[0])
		}
		expectedRemote := clientConn.LocalAddr().(*net.UDPAddr).AddrPort()
		if result.remote != expectedRemote {
			t.Fatalf("expected remote %s, got %s", expectedRemote, result.remote)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receive did not return the queued packet after reconnect")
	}
	err = bind.Close()
	if err != nil {
		t.Fatal(err)
	}
}

func TestClientBindConcurrentSendReceive(t *testing.T) {
	ctx := context.Background()
	localConn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer localConn.Close()
	sinkConn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sinkConn.Close()
	sinkEndpoint := remoteEndpoint(M.SocksaddrFromNet(sinkConn.LocalAddr()).Unwrap().AddrPort())
	dialer := &clientBindTestDialer{
		listenPacket: func(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
			return localConn, nil
		},
	}
	bind := NewClientBind(ctx, logger.NOP(), dialer, M.Socksaddr{Addr: netip.IPv4Unspecified()}, [3]uint8{})
	receiveFunctions, _, err := bind.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	receive := receiveFunctions[0]
	start := make(chan struct{})
	var sendGroup sync.WaitGroup
	for i := 0; i < 4; i++ {
		sendGroup.Add(1)
		go func() {
			defer sendGroup.Done()
			<-start
			for j := 0; j < 16; j++ {
				err := bind.Send([][]byte{make([]byte, 8)}, sinkEndpoint, 0)
				if err != nil {
					return
				}
			}
		}()
	}
	resultChannel := make(chan clientBindReceiveResult, 1)
	go func() {
		<-start
		resultChannel <- callClientBindReceive(bind, receive)
	}()
	close(start)
	clientConn, err := net.DialUDP("udp4", nil, localConn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.Close()
	_, err = clientConn.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-resultChannel:
		if result.err != nil {
			t.Fatalf("unexpected receive error: %v", result.err)
		}
		if result.count != 1 {
			t.Fatalf("expected 1 packet, got %d", result.count)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receive did not complete")
	}
	sendDone := make(chan struct{})
	go func() {
		sendGroup.Wait()
		close(sendDone)
	}()
	select {
	case <-sendDone:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent send did not complete")
	}
	err = bind.Close()
	if err != nil {
		t.Fatal(err)
	}
}

func TestClientBindListenPacketWithPeerDestination(t *testing.T) {
	ctx := context.Background()
	clientSocket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer clientSocket.Close()
	peerDestination := M.SocksaddrFromNetIP(netip.MustParseAddrPort("198.51.100.1:51820"))
	dialer := &clientBindTestDialer{
		listenPacket: func(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
			return clientSocket, nil
		},
	}
	reserved := [3]uint8{0xaa, 0xbb, 0xcc}
	bind := NewClientBind(ctx, logger.NOP(), dialer, peerDestination, reserved)
	receiveFunctions, _, err := bind.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	receive := receiveFunctions[0]
	resultChannel := make(chan clientBindReceiveResult, 1)
	go func() {
		resultChannel <- callClientBindReceive(bind, receive)
	}()
	peerReplySocket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peerReplySocket.Close()
	_, err = peerReplySocket.WriteTo([]byte{1, 2, 3, 4, 5, 6, 7, 8}, clientSocket.LocalAddr())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-resultChannel:
		if result.err != nil {
			t.Fatalf("unexpected receive error: %v", result.err)
		}
		if result.count != 1 {
			t.Fatalf("expected 1 packet, got %d", result.count)
		}
		expectedRemote := peerReplySocket.LocalAddr().(*net.UDPAddr).AddrPort()
		if result.remote != expectedRemote {
			t.Fatalf("expected packet from %s to be accepted, got %s", expectedRemote, result.remote)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receive did not complete")
	}
	listenDests, dialDests := dialer.destinations()
	if len(dialDests) != 0 {
		t.Fatalf("expected no DialContext calls, got %d", len(dialDests))
	}
	if len(listenDests) != 1 {
		t.Fatalf("expected one ListenPacket call, got %d", len(listenDests))
	}
	if listenDests[0] != peerDestination {
		t.Fatalf("expected ListenPacket destination %s, got %s", peerDestination, listenDests[0])
	}
	sendEndpoint := remoteEndpoint(peerReplySocket.LocalAddr().(*net.UDPAddr).AddrPort())
	err = bind.Send([][]byte{make([]byte, 8)}, sendEndpoint, 0)
	if err != nil {
		t.Fatal(err)
	}
	replyBuffer := make([]byte, 64)
	err = peerReplySocket.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	readN, _, err := peerReplySocket.ReadFrom(replyBuffer)
	if err != nil {
		t.Fatal(err)
	}
	if readN != 8 {
		t.Fatalf("expected 8 bytes, got %d", readN)
	}
	if replyBuffer[1] != reserved[0] || replyBuffer[2] != reserved[1] || replyBuffer[3] != reserved[2] {
		t.Fatalf("expected reserved bytes %x, got %x", reserved, replyBuffer[1:4])
	}
	err = bind.Close()
	if err != nil {
		t.Fatal(err)
	}
}
