//go:build with_utls

package tls

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"

	utls "github.com/metacubex/utls"
	"github.com/stretchr/testify/require"
)

func TestParseRealityClientVersion(t *testing.T) {
	version, err := parseRealityClientVersion("26.3.27")
	require.NoError(t, err)
	require.Equal(t, []byte{26, 3, 27}, version)

	version, err = parseRealityClientVersion("1.8")
	require.NoError(t, err)
	require.Equal(t, []byte{1, 8, 0}, version)

	_, err = parseRealityClientVersion("26.3.27.1")
	require.Error(t, err)
}

func TestRealityServerHandshakeCancellationReachesSilentClientAndTarget(t *testing.T) {
	clientPeer, serverSocket := net.Pipe()
	targetSocket, targetPeer := net.Pipe()
	defer clientPeer.Close()
	defer targetPeer.Close()
	trackedClient := &deadlineTrackingConn{Conn: serverSocket}
	trackedTarget := &deadlineTrackingConn{Conn: targetSocket}
	targetDialed := make(chan struct{})

	privateKey := make([]byte, 32)
	if _, err := rand.Read(privateKey); err != nil {
		t.Fatal(err)
	}
	config := &RealityServerConfig{
		config: &utls.RealityConfig{
			DialContext: func(context.Context, string, string) (net.Conn, error) {
				close(targetDialed)
				return trackedTarget, nil
			},
			Type:        "tcp",
			Dest:        "target.test:443",
			ServerNames: map[string]bool{"example.com": true},
			PrivateKey:  privateKey,
			Config:      utls.Config{},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := config.ServerHandshake(ctx, trackedClient)
		result <- err
	}()
	select {
	case <-targetDialed:
	case <-time.After(time.Second):
		t.Fatal("REALITY target was not dialed")
	}
	cancel()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handshake error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled REALITY handshake did not join")
	}
	if trackedClient.deadlines.Load() == 0 || trackedTarget.deadlines.Load() == 0 {
		t.Fatalf("deadline propagation counts: client=%d target=%d", trackedClient.deadlines.Load(), trackedTarget.deadlines.Load())
	}
	if trackedClient.closes.Load() == 0 || trackedTarget.closes.Load() == 0 {
		t.Fatalf("cancellation close counts: client=%d target=%d", trackedClient.closes.Load(), trackedTarget.closes.Load())
	}

	assertRealityPeerClosed(t, clientPeer)
	assertRealityPeerClosed(t, targetPeer)
}

type deadlineTrackingConn struct {
	net.Conn
	deadlines atomic.Int32
	closes    atomic.Int32
}

func (c *deadlineTrackingConn) SetDeadline(deadline time.Time) error {
	c.deadlines.Add(1)
	return c.Conn.SetDeadline(deadline)
}

func (c *deadlineTrackingConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func assertRealityPeerClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("peer remained readable after handshake cancellation")
	}
}

func TestNewRealityServerRejectsClientAuthenticationOptions(t *testing.T) {
	newOptions := func() option.InboundTLSOptions {
		return option.InboundTLSOptions{
			Enabled: true,
			Reality: &option.InboundRealityOptions{},
		}
	}
	tests := []struct {
		name    string
		apply   func(options *option.InboundTLSOptions)
		message string
	}{
		{
			name: "client_authentication",
			apply: func(options *option.InboundTLSOptions) {
				options.ClientAuthentication = option.ClientAuthType(tls.RequestClientCert)
			},
			message: "client authentication is unavailable in reality",
		},
		{
			name: "client_certificate",
			apply: func(options *option.InboundTLSOptions) {
				options.ClientCertificate = badoption.Listable[string]{"client"}
			},
			message: "client authentication is unavailable in reality",
		},
		{
			name: "client_certificate_path",
			apply: func(options *option.InboundTLSOptions) {
				options.ClientCertificatePath = badoption.Listable[string]{"client.pem"}
			},
			message: "client authentication is unavailable in reality",
		},
		{
			name: "client_certificate_public_key_sha256",
			apply: func(options *option.InboundTLSOptions) {
				options.ClientCertificatePublicKeySHA256 = badoption.Listable[[]byte]{[]byte{1}}
			},
			message: "client authentication is unavailable in reality",
		},
		{
			name: "certificate",
			apply: func(options *option.InboundTLSOptions) {
				options.Certificate = badoption.Listable[string]{"certificate"}
			},
			message: "certificate is unavailable in reality",
		},
		{
			name: "certificate_path",
			apply: func(options *option.InboundTLSOptions) {
				options.CertificatePath = "certificate.pem"
			},
			message: "certificate is unavailable in reality",
		},
		{
			name: "key",
			apply: func(options *option.InboundTLSOptions) {
				options.Key = badoption.Listable[string]{"key"}
			},
			message: "key is unavailable in reality",
		},
		{
			name: "key_path",
			apply: func(options *option.InboundTLSOptions) {
				options.KeyPath = "key.pem"
			},
			message: "key is unavailable in reality",
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			options := newOptions()
			testCase.apply(&options)
			_, err := NewRealityServer(context.Background(), nil, options)
			require.ErrorContains(t, err, testCase.message)
		})
	}
	t.Run("no client authentication", func(t *testing.T) {
		_, err := NewRealityServer(context.Background(), nil, newOptions())
		require.Error(t, err)
		require.NotContains(t, err.Error(), "client authentication is unavailable in reality")
		require.Contains(t, err.Error(), "invalid private key")
	})
}
