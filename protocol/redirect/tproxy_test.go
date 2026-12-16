package redirect

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"runtime"
	"sync"
	"testing"

	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

// requireTProxySocketAccess skips tests that create write-back sockets. On
// Linux they set IP_TRANSPARENT, which requires CAP_NET_ADMIN, so unprivileged
// runs must opt in (CI runs unix tests with `go test -exec sudo`).
func requireTProxySocketAccess(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		t.Skip("tproxy socket tests require root/CAP_NET_ADMIN on unix; re-run with `go test -exec sudo`")
	}
}

// testTemporaryDestination returns a loopback destination distinct from the
// writer destination (127.0.0.1:0). An ephemeral port is used instead of a
// privileged one, and 127.0.0.1 instead of 127.0.0.2 because the latter is not
// assigned to the loopback interface on macOS by default.
func testTemporaryDestination(t *testing.T) M.Socksaddr {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addrPort := conn.LocalAddr().(*net.UDPAddr).AddrPort()
	err = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	return M.SocksaddrFrom(addrPort.Addr(), addrPort.Port())
}

func testUDPSource(t *testing.T) netip.AddrPort {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	return conn.LocalAddr().(*net.UDPAddr).AddrPort()
}

func newTestTProxyWriter(t *testing.T, source netip.AddrPort, destination M.Socksaddr) *tproxyPacketWriter {
	t.Helper()
	ctx := log.ContextWithNewID(context.Background())
	l := listener.New(listener.Options{
		Context: ctx,
		Logger:  log.NewNOPFactory().Logger(),
	})
	return &tproxyPacketWriter{
		ctx:         ctx,
		listener:    l,
		source:      source,
		destination: destination,
	}
}

func testBuffer() *buf.Buffer {
	buffer := buf.New()
	_, _ = buffer.Write([]byte("ping"))
	return buffer
}

func TestTProxyPacketWriterClosed(t *testing.T) {
	source := testUDPSource(t)
	destination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 0)
	w := newTestTProxyWriter(t, source, destination)
	w.close()
	w.close()
	_, err := w.cachedConn()
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected net.ErrClosed, got %v", err)
	}
	err = w.WritePacket(testBuffer(), destination)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected net.ErrClosed from write, got %v", err)
	}
}

func TestTProxyPacketWriterTemporaryDestination(t *testing.T) {
	requireTProxySocketAccess(t)
	source := testUDPSource(t)
	destination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 0)
	w := newTestTProxyWriter(t, source, destination)
	otherDestination := testTemporaryDestination(t)
	err := w.WritePacket(testBuffer(), otherDestination)
	if err != nil {
		t.Fatal(err)
	}
	if w.conn != nil {
		t.Fatal("expected temporary destination not to be cached")
	}
	err = w.WritePacket(testBuffer(), destination)
	if err != nil {
		t.Fatal(err)
	}
	if w.conn == nil {
		t.Fatal("expected destination connection to be cached")
	}
	w.close()
	if w.conn == nil || !w.closed {
		t.Fatal("expected cached connection to stay referenced after close")
	}
}

func TestTProxyPacketWriterWriteErrorRetainsConn(t *testing.T) {
	requireTProxySocketAccess(t)
	source := testUDPSource(t)
	destination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 0)
	w := newTestTProxyWriter(t, source, destination)
	err := w.WritePacket(testBuffer(), destination)
	if err != nil {
		t.Fatal(err)
	}
	cached := w.conn
	if cached == nil {
		t.Fatal("expected connection to be cached")
	}
	err = cached.Close()
	if err != nil {
		t.Fatal(err)
	}
	err = w.WritePacket(testBuffer(), destination)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected net.ErrClosed, got %v", err)
	}
	if w.conn != cached {
		t.Fatal("expected failed cached connection to stay accounted for until close")
	}
	w.close()
}

func TestTProxyPacketWriterConcurrentClose(t *testing.T) {
	requireTProxySocketAccess(t)
	for range 10 {
		source := testUDPSource(t)
		destination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 0)
		w := newTestTProxyWriter(t, source, destination)
		var waitGroup sync.WaitGroup
		for range 4 {
			waitGroup.Add(1)
			go func() {
				defer waitGroup.Done()
				for range 50 {
					_ = w.WritePacket(testBuffer(), destination)
				}
			}()
		}
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			w.close()
		}()
		waitGroup.Wait()
		w.close()
		_, err := w.cachedConn()
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("expected net.ErrClosed, got %v", err)
		}
	}
}
