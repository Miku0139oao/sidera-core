package tsubasa

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"testing"
	"time"
)

// The interoperability tests below run against a live tsubasa server (for
// example `tsubasa-tun -mode server -streams ...`, or a relay.Server built
// from the tsubasa module). They are skipped unless the environment names one.
//
//	SIDERA_TSUBASA_INTEROP_SERVER=127.0.0.1:15300
//	SIDERA_TSUBASA_INTEROP_PASSWORD=...
//	SIDERA_TSUBASA_INTEROP_TCP=127.0.0.1:18080
//	SIDERA_TSUBASA_INTEROP_UDP=127.0.0.1:18081
//	SIDERA_TSUBASA_INTEROP_UDP_DOMAIN=localhost:18081
func interopEnvironment(t *testing.T) (server, password, tcpAddr, udpAddr, udpDomain string) {
	t.Helper()
	server = os.Getenv("SIDERA_TSUBASA_INTEROP_SERVER")
	if server == "" {
		t.Skip("SIDERA_TSUBASA_INTEROP_SERVER is not set")
	}
	return server,
		os.Getenv("SIDERA_TSUBASA_INTEROP_PASSWORD"),
		os.Getenv("SIDERA_TSUBASA_INTEROP_TCP"),
		os.Getenv("SIDERA_TSUBASA_INTEROP_UDP"),
		os.Getenv("SIDERA_TSUBASA_INTEROP_UDP_DOMAIN")
}

func interopDial(t *testing.T, config *Config, server string) *Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var systemDialer net.Dialer
	client, err := config.Dial(ctx, func(ctx context.Context) (net.Conn, error) {
		return systemDialer.DialContext(ctx, "udp", server)
	})
	if err != nil {
		t.Fatalf("dial %s: %v", server, err)
	}
	t.Cleanup(client.Close)
	return client
}

func interopTCPEcho(t *testing.T, client *Client, target string) {
	t.Helper()
	stream, err := client.OpenStream(context.Background(), target)
	if err != nil {
		t.Fatalf("open stream to %s: %v", target, err)
	}
	defer stream.Close()
	if err = stream.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	small := []byte("tsubasa interop echo")
	if _, err = stream.Write(small); err != nil {
		t.Fatalf("write small: %v", err)
	}
	echo := make([]byte, len(small))
	if _, err = ioReadFull(stream, echo); err != nil {
		t.Fatalf("read small: %v", err)
	}
	if !bytes.Equal(echo, small) {
		t.Fatalf("small echo %q", echo)
	}

	payload := make([]byte, 300<<10)
	for i := range payload {
		payload[i] = byte(i*31 + i>>8)
	}
	writeResult := make(chan error, 1)
	go func() {
		_, writeErr := stream.Write(payload)
		if writeErr == nil {
			if closeWriter, ok := stream.(interface{ CloseWrite() error }); ok {
				writeErr = closeWriter.CloseWrite()
			}
		}
		writeResult <- writeErr
	}()
	received, err := ioReadAll(stream)
	if err != nil {
		t.Fatalf("read large echo: %v", err)
	}
	if err = <-writeResult; err != nil {
		t.Fatalf("write large echo: %v", err)
	}
	if !bytes.Equal(received, payload) {
		t.Fatalf("large echo mismatch: got %d bytes, want %d", len(received), len(payload))
	}
}

func interopUDPEcho(t *testing.T, client *Client, target net.Addr, wantFrom string) {
	t.Helper()
	session, err := client.ListenPacket()
	if err != nil {
		t.Fatalf("listen packet: %v", err)
	}
	defer session.Close()
	if err = session.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	const count = 8
	for i := range count {
		message := []byte(fmt.Sprintf("datagram %d from tsubasa interop", i))
		if _, err = session.WriteTo(message, target); err != nil {
			t.Fatalf("write datagram %d: %v", i, err)
		}
		reply := make([]byte, 1500)
		n, from, readErr := session.ReadFrom(reply)
		if readErr != nil {
			t.Fatalf("read datagram %d: %v", i, readErr)
		}
		if string(reply[:n]) != string(message) {
			t.Fatalf("datagram %d reply %q, want %q", i, reply[:n], message)
		}
		if from.String() != wantFrom {
			t.Fatalf("datagram %d from %v, want %s", i, from, wantFrom)
		}
	}
}

func interopConfigs() []struct {
	name   string
	config *Config
} {
	return []struct {
		name   string
		config *Config
	}{
		{"single", &Config{Paths: 1, MTU: 1452}},
		{"paths-fec", &Config{Paths: 4, MTU: 1452, FEC: true}},
		{"obfs", &Config{Paths: 2, MTU: 1452, FEC: true, Obfs: true, ObfsPrefix: "none"}},
		{"obfs-tls", &Config{Paths: 1, MTU: 1452, Obfs: true, ObfsPrefix: "tls"}},
	}
}

func TestInteropTCP(t *testing.T) {
	server, password, tcpAddr, _, _ := interopEnvironment(t)
	if tcpAddr == "" {
		t.Skip("SIDERA_TSUBASA_INTEROP_TCP is not set")
	}
	for _, tc := range interopConfigs() {
		t.Run(tc.name, func(t *testing.T) {
			tc.config.Password = password
			client := interopDial(t, tc.config, server)
			interopTCPEcho(t, client, tcpAddr)
		})
	}
}

func TestInteropUDP(t *testing.T) {
	server, password, _, udpAddr, udpDomain := interopEnvironment(t)
	if udpAddr == "" {
		t.Skip("SIDERA_TSUBASA_INTEROP_UDP is not set")
	}
	addrPort := netip.MustParseAddrPort(udpAddr)
	for _, tc := range interopConfigs() {
		t.Run(tc.name, func(t *testing.T) {
			tc.config.Password = password
			client := interopDial(t, tc.config, server)
			interopUDPEcho(t, client, net.UDPAddrFromAddrPort(addrPort), addrPort.String())
			if udpDomain != "" {
				interopUDPEcho(t, client, domainAddr(udpDomain), udpDomain)
			}
		})
	}
}

func TestInteropConcurrentStreams(t *testing.T) {
	server, password, tcpAddr, _, _ := interopEnvironment(t)
	if tcpAddr == "" {
		t.Skip("SIDERA_TSUBASA_INTEROP_TCP is not set")
	}
	client := interopDial(t, &Config{Password: password, Paths: 2, MTU: 1452, FEC: true}, server)
	const workers = 8
	var waitGroup sync.WaitGroup
	errs := make(chan error, workers)
	for worker := range workers {
		waitGroup.Go(func() {
			stream, err := client.OpenStream(context.Background(), tcpAddr)
			if err != nil {
				errs <- err
				return
			}
			defer stream.Close()
			_ = stream.SetDeadline(time.Now().Add(30 * time.Second))
			payload := bytes.Repeat([]byte{byte('a' + worker)}, 32<<10)
			writeErr := make(chan error, 1)
			go func() {
				_, err := stream.Write(payload)
				if err == nil {
					if closeWriter, ok := stream.(interface{ CloseWrite() error }); ok {
						err = closeWriter.CloseWrite()
					}
				}
				writeErr <- err
			}()
			received, err := ioReadAll(stream)
			if err != nil {
				errs <- err
				return
			}
			if err = <-writeErr; err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(received, payload) {
				errs <- errors.New("concurrent echo mismatch")
			}
		})
	}
	waitGroup.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func ioReadFull(reader net.Conn, buffer []byte) (int, error) {
	read := 0
	for read < len(buffer) {
		n, err := reader.Read(buffer[read:])
		read += n
		if err != nil {
			return read, err
		}
	}
	return read, nil
}

func ioReadAll(reader net.Conn) ([]byte, error) {
	var result bytes.Buffer
	buffer := make([]byte, 32<<10)
	for {
		n, err := reader.Read(buffer)
		result.Write(buffer[:n])
		if err != nil {
			if errors.Is(err, io.EOF) {
				return result.Bytes(), nil
			}
			return result.Bytes(), err
		}
	}
}
