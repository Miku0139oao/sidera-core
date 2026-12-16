package redirect

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"

	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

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
	source := testUDPSource(t)
	destination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 0)
	w := newTestTProxyWriter(t, source, destination)
	otherDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), 1)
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
