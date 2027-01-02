package tsubasa

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type delayedPacket struct {
	data []byte
	from net.Addr
	at   time.Time
}

// simulatedLink wraps a net.PacketConn and adds symmetric one-way latency and
// optional periodic packet loss so we can reproduce WAN BDP/pacing/recovery
// behavior deterministically in unit tests.
type simulatedLink struct {
	net.PacketConn
	delay     time.Duration
	lossEvery uint64 // drop 1 in N packets when > 0
	sent      atomic.Uint64
	mu        sync.Mutex
	queue     []delayedPacket
	closed    chan struct{}
	ready     chan struct{}
	once      sync.Once
}

func newSimulatedLink(pc net.PacketConn, oneWay time.Duration, lossEvery uint64) *simulatedLink {
	l := &simulatedLink{
		PacketConn: pc,
		delay:      oneWay,
		lossEvery:  lossEvery,
		closed:     make(chan struct{}),
		ready:      make(chan struct{}, 1),
	}
	go l.flushLoop()
	return l
}

func (l *simulatedLink) flushLoop() {
	t := time.NewTimer(time.Hour)
	defer t.Stop()
	for {
		l.mu.Lock()
		if len(l.queue) == 0 {
			l.mu.Unlock()
			select {
			case <-l.ready:
				continue
			case <-l.closed:
				return
			}
		}
		wait := time.Until(l.queue[0].at)
		if wait <= 0 {
			pkt := l.queue[0]
			l.queue = l.queue[1:]
			l.mu.Unlock()
			_, _ = l.PacketConn.WriteTo(pkt.data, pkt.from)
			continue
		}
		l.mu.Unlock()
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		t.Reset(wait)
		select {
		case <-t.C:
		case <-l.ready:
		case <-l.closed:
			return
		}
	}
}

func (l *simulatedLink) WriteTo(p []byte, addr net.Addr) (int, error) {
	if l.lossEvery > 0 && l.sent.Add(1)%l.lossEvery == 0 {
		return len(p), nil
	}
	if l.delay <= 0 {
		return l.PacketConn.WriteTo(p, addr)
	}
	cp := append([]byte(nil), p...)
	l.mu.Lock()
	l.queue = append(l.queue, delayedPacket{data: cp, from: addr, at: time.Now().Add(l.delay)})
	l.mu.Unlock()
	select {
	case l.ready <- struct{}{}:
	default:
	}
	return len(p), nil
}

func (l *simulatedLink) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.PacketConn.Close()
}

func TestServerClientWANConcurrency(t *testing.T) {
	const (
		password  = "wan-test-password-12345"
		totalSize = 5 << 20 // 5 MiB download (matches router test)
		chunkSize = 32 << 10
		oneWay    = 25 * time.Millisecond // 50 ms RTT (matches SG)
	)
	rawPC, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Loss 1 in 200 packets (~0.5%) simulates real WAN bursts.
	srvPC := newSimulatedLink(rawPC, oneWay, 200)
	payload := bytes.Repeat([]byte{0x42}, chunkSize)
	srv, err := NewServer(context.Background(), srvPC, ServerConfig{
		Password:   password,
		MTU:        1452,
		FEC:        true,
		Obfs:       true,
		ObfsPrefix: "tls",
		ConnWindow: 16 << 20,
		OnStream: func(_ context.Context, conn net.Conn, target string, _ net.Addr) {
			defer conn.Close()
			if target == "ping:80" {
				_, _ = io.Copy(conn, conn)
				return
			}
			rem := totalSize
			for rem > 0 {
				n := min(rem, len(payload))
				w, err := conn.Write(payload[:n])
				if err != nil {
					return
				}
				rem -= w
			}
		},
	})
	if err != nil {
		_ = srvPC.Close()
		t.Fatal(err)
	}
	srv.Start()
	defer srv.Close()

	cfg := Config{
		Password:   password,
		Paths:      1,
		MTU:        1452,
		FEC:        true,
		Obfs:       true,
		ObfsPrefix: "tls",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := cfg.Dial(ctx, func(_ context.Context) (net.Conn, error) {
		return net.Dial("udp4", rawPC.LocalAddr().String())
	})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer client.Close()

	dlStream, err := client.OpenStream(ctx, "dl:443")
	if err != nil {
		t.Fatalf("OpenStream dl: %v", err)
	}
	defer dlStream.Close()

	start := time.Now()
	var pingErr atomic.Value
	var maxPing atomic.Int64
	doneDL := make(chan struct{})
	go func() {
		defer close(doneDL)
		_, _ = io.CopyN(io.Discard, dlStream, totalSize)
	}()

	// Concurrent keep-alive pings during the 5 MiB download!
	pingStream, err := client.OpenStream(ctx, "ping:80")
	if err != nil {
		t.Fatalf("OpenStream ping: %v", err)
	}
	defer pingStream.Close()
	for i := range 5 {
		t0 := time.Now()
		msg := fmt.Appendf(nil, "ping-%d\n", i)
		_ = pingStream.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := pingStream.Write(msg); err != nil {
			pingErr.Store(err)
			break
		}
		got := make([]byte, len(msg))
		if _, err := io.ReadFull(pingStream, got); err != nil {
			pingErr.Store(err)
			break
		}
		if d := time.Since(t0).Nanoseconds(); d > maxPing.Load() {
			maxPing.Store(d)
		}
	}
	<-doneDL
	elapsed := time.Since(start)
	mbps := float64(totalSize) / elapsed.Seconds() / (1 << 20)
	t.Logf("WAN 50ms RTT 0.5%% loss: 5MiB in %v (%.2f MB/s), max concurrent ping=%v",
		elapsed.Round(time.Millisecond), mbps, time.Duration(maxPing.Load()).Round(time.Millisecond))
	if v := pingErr.Load(); v != nil {
		t.Fatalf("concurrent ping failed: %v", v)
	}
}
