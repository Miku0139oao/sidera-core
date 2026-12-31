package tsubasa

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"
)

func startTestServer(t *testing.T, cfg ServerConfig) (*Server, string) {
	t.Helper()
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(context.Background(), pc, cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	srv.Start()
	t.Cleanup(func() { _ = srv.Close() })
	return srv, pc.LocalAddr().String()
}

func TestServerClientRoundTrip(t *testing.T) {
	cases := []struct {
		name       string
		fec        bool
		obfs       bool
		obfsPrefix string
	}{
		{name: "plain"},
		{name: "fec", fec: true},
		{name: "obfs_none", obfs: true, obfsPrefix: "none"},
		{name: "obfs_tls_fec", fec: true, obfs: true, obfsPrefix: "tls"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const password = "test-shared-password-12345"
			_, addr := startTestServer(t, ServerConfig{
				Password:   password,
				MTU:        1452,
				FEC:        tc.fec,
				Obfs:       tc.obfs,
				ObfsPrefix: tc.obfsPrefix,
				ConnWindow: 16 << 20,
				OnStream: func(_ context.Context, conn net.Conn, target string, _ net.Addr) {
					defer conn.Close()
					if target != "echo.test:443" {
						return
					}
					_, _ = io.Copy(conn, conn)
				},
				OnPacket: func(_ context.Context, conn net.PacketConn, _ string, _ net.Addr) {
					defer conn.Close()
					buf := make([]byte, 2048)
					for {
						n, from, err := conn.ReadFrom(buf)
						if err != nil {
							return
						}
						_, _ = conn.WriteTo(buf[:n], from)
					}
				},
			})

			clientCfg := Config{
				Password:   password,
				Paths:      1,
				MTU:        1452,
				FEC:        tc.fec,
				Obfs:       tc.obfs,
				ObfsPrefix: tc.obfsPrefix,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			client, err := clientCfg.Dial(ctx, func(_ context.Context) (net.Conn, error) {
				return net.Dial("udp4", addr)
			})
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer client.Close()

			// TCP stream echo (multiple concurrent streams)
			var wg sync.WaitGroup
			for i := range 4 {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					st, err := client.OpenStream(ctx, "echo.test:443")
					if err != nil {
						t.Errorf("stream %d OpenStream: %v", id, err)
						return
					}
					defer st.Close()
					payload := bytes.Repeat([]byte{byte('A' + id)}, 4096)
					if _, err := st.Write(payload); err != nil {
						t.Errorf("stream %d Write: %v", id, err)
						return
					}
					got := make([]byte, len(payload))
					if _, err := io.ReadFull(st, got); err != nil {
						t.Errorf("stream %d ReadFull: %v", id, err)
						return
					}
					if !bytes.Equal(got, payload) {
						t.Errorf("stream %d echo mismatch", id)
					}
				}(i)
			}
			wg.Wait()

			// UDP datagram echo
			pconn, err := client.ListenPacket()
			if err != nil {
				t.Fatalf("ListenPacket: %v", err)
			}
			defer pconn.Close()
			_ = pconn.SetDeadline(time.Now().Add(5 * time.Second))
			dst := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("1.1.1.1:53"))
			want := []byte("tsubasa-udp-echo-payload")
			if _, err := pconn.WriteTo(want, dst); err != nil {
				t.Fatalf("WriteTo: %v", err)
			}
			buf := make([]byte, 256)
			n, _, err := pconn.ReadFrom(buf)
			if err != nil {
				t.Fatalf("ReadFrom: %v", err)
			}
			if !bytes.Equal(buf[:n], want) {
				t.Fatalf("UDP echo mismatch: got %q want %q", buf[:n], want)
			}
		})
	}
}

func TestServerPacketConnectionDestinationAddress(t *testing.T) {
	const password = "test-shared-password-12345"
	const target = "9.9.9.9:53"
	fromCh := make(chan string, 1)
	_, addr := startTestServer(t, ServerConfig{
		Password:   password,
		MTU:        1452,
		FEC:        true,
		ConnWindow: 16 << 20,
		OnPacket: func(_ context.Context, conn net.PacketConn, dst string, _ net.Addr) {
			defer conn.Close()
			if dst != target {
				return
			}
			buf := make([]byte, 2048)
			for {
				n, from, err := conn.ReadFrom(buf)
				if err != nil {
					return
				}
				// The inbound packet connection must report the flow target as
				// the packet address so the router forwards to the destination
				// instead of sending the datagram back at the client.
				select {
				case fromCh <- from.String():
				default:
				}
				_, _ = conn.WriteTo(buf[:n], from)
			}
		},
	})
	clientCfg := Config{Password: password, Paths: 1, MTU: 1452, FEC: true}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := clientCfg.Dial(ctx, func(_ context.Context) (net.Conn, error) {
		return net.Dial("udp4", addr)
	})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer client.Close()
	pconn, err := client.ListenPacket()
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	defer pconn.Close()
	_ = pconn.SetDeadline(time.Now().Add(5 * time.Second))
	dst := net.UDPAddrFromAddrPort(netip.MustParseAddrPort(target))
	want := []byte("packet-destination-address")
	if _, err = pconn.WriteTo(want, dst); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	buf := make([]byte, 256)
	n, from, err := pconn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if !bytes.Equal(buf[:n], want) {
		t.Fatalf("echo mismatch: got %q want %q", buf[:n], want)
	}
	if from.String() != target {
		t.Fatalf("reply from %v, want %s", from, target)
	}
	select {
	case got := <-fromCh:
		if got != target {
			t.Fatalf("server ReadFrom address %q, want %q", got, target)
		}
	default:
		t.Fatal("server OnPacket did not report the datagram")
	}
}

func BenchmarkServerClientDownload(b *testing.B) {
	const password = "bench-shared-password-12345"
	const chunkSize = 32 << 10
	payload := bytes.Repeat([]byte{0x5a}, chunkSize)
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	srv, err := NewServer(context.Background(), pc, ServerConfig{
		Password:   password,
		MTU:        1452,
		FEC:        true,
		Obfs:       true,
		ObfsPrefix: "tls",
		ConnWindow: 32 << 20,
		OnStream: func(_ context.Context, conn net.Conn, _ string, _ net.Addr) {
			defer conn.Close()
			for {
				if _, err := conn.Write(payload); err != nil {
					return
				}
			}
		},
	})
	if err != nil {
		_ = pc.Close()
		b.Fatal(err)
	}
	srv.Start()
	defer srv.Close()

	clientCfg := Config{
		Password:   password,
		Paths:      1,
		MTU:        1452,
		FEC:        true,
		Obfs:       true,
		ObfsPrefix: "tls",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := clientCfg.Dial(ctx, func(_ context.Context) (net.Conn, error) {
		return net.Dial("udp4", pc.LocalAddr().String())
	})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	st, err := client.OpenStream(ctx, "bench:443")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	buf := make([]byte, chunkSize)
	b.SetBytes(chunkSize)
	b.ResetTimer()
	for range b.N {
		if _, err := io.ReadFull(st, buf); err != nil {
			b.Fatal(err)
		}
	}
}
