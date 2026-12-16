package tls

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"

	"github.com/stretchr/testify/require"
)

type testTLSCertificate struct {
	certificate  tls.Certificate
	certPEM      []string
	keyPEM       []string
	publicKeyPin []byte
}

func generateTestTLSCertificate(t *testing.T, serverName string) testTLSCertificate {
	t.Helper()
	privateKeyPEM, publicKeyPEM, err := GenerateCertificate(nil, nil, time.Now, serverName, time.Now().Add(time.Hour))
	require.NoError(t, err)
	pair, err := tls.X509KeyPair(publicKeyPEM, privateKeyPEM)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	require.NoError(t, err)
	marshaledKey, err := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	require.NoError(t, err)
	pin := sha256.Sum256(marshaledKey)
	return testTLSCertificate{
		certificate:  pair,
		certPEM:      []string{string(publicKeyPEM)},
		keyPEM:       []string{string(privateKeyPEM)},
		publicKeyPin: pin[:],
	}
}

func newTestTLSClientConfig(t *testing.T, clientCertificate *testTLSCertificate) *tls.Config {
	t.Helper()
	clientConfig := &tls.Config{
		ServerName:         "example.com",
		InsecureSkipVerify: true, //nolint:gosec
	}
	if clientCertificate != nil {
		clientConfig.Certificates = []tls.Certificate{clientCertificate.certificate}
	}
	return clientConfig
}

func handshakeWithSTDServer(t *testing.T, serverConfig ServerConfig, clientConfig *tls.Config) (serverErr error, clientErr error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()
	deadline := time.Now().Add(5 * time.Second)
	_ = clientConn.SetDeadline(deadline)
	_ = serverConn.SetDeadline(deadline)
	serverResult := make(chan error, 1)
	go func() {
		serverTLSConn, err := serverConfig.Server(serverConn)
		if err == nil {
			err = serverTLSConn.HandshakeContext(context.Background())
		}
		serverResult <- err
	}()
	clientTLSConn := tls.Client(clientConn, clientConfig)
	clientErr = clientTLSConn.Handshake()
	serverErr = <-serverResult
	return serverErr, clientErr
}

func TestSTDServerClientCertificatePublicKeySHA256VerifyIfGiven(t *testing.T) {
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	pinnedCertificate := generateTestTLSCertificate(t, "pinned.example.com")
	otherCertificate := generateTestTLSCertificate(t, "other.example.com")
	options := option.InboundTLSOptions{
		Enabled:                          true,
		Certificate:                      badoption.Listable[string](serverCertificate.certPEM),
		Key:                              badoption.Listable[string](serverCertificate.keyPEM),
		ClientAuthentication:             option.ClientAuthType(tls.VerifyClientCertIfGiven),
		ClientCertificatePublicKeySHA256: badoption.Listable[[]byte]{pinnedCertificate.publicKeyPin},
	}
	serverConfig, err := NewSTDServer(context.Background(), nil, options)
	require.NoError(t, err)

	t.Run("without certificate", func(t *testing.T) {
		serverErr, clientErr := handshakeWithSTDServer(t, serverConfig, newTestTLSClientConfig(t, nil))
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
	})

	t.Run("pinned certificate", func(t *testing.T) {
		serverErr, clientErr := handshakeWithSTDServer(t, serverConfig, newTestTLSClientConfig(t, &pinnedCertificate))
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
	})

	t.Run("different certificate", func(t *testing.T) {
		serverErr, _ := handshakeWithSTDServer(t, serverConfig, newTestTLSClientConfig(t, &otherCertificate))
		require.Error(t, serverErr)
	})
}
