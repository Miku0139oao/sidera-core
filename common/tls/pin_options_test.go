package tls

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"

	"github.com/stretchr/testify/require"
)

func TestSTDServerRejectsIgnoredClientCertificateRestriction(t *testing.T) {
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	clientCertificate := generateTestTLSCertificate(t, "client.example.com")
	for _, mode := range []tls.ClientAuthType{tls.RequestClientCert, tls.RequireAnyClientCert} {
		_, err := NewSTDServer(context.Background(), nil, option.InboundTLSOptions{
			Enabled:                          true,
			Certificate:                      badoption.Listable[string](serverCertificate.certPEM),
			Key:                              badoption.Listable[string](serverCertificate.keyPEM),
			ClientAuthentication:             option.ClientAuthType(mode),
			ClientCertificatePublicKeySHA256: badoption.Listable[[]byte]{clientCertificate.publicKeyPin},
		})
		require.ErrorContains(t, err, "client_authentication")
	}
}

func TestSTDClientPublicKeyPinWithDisabledSNI(t *testing.T) {
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	otherCertificate := generateTestTLSCertificate(t, "example.com")
	handshake := func(pin []byte) error {
		config, err := NewSTDClient(context.Background(), nil, "example.com", option.OutboundTLSOptions{
			Enabled:                    true,
			DisableSNI:                 true,
			CertificatePublicKeySHA256: badoption.Listable[[]byte]{pin},
		})
		require.NoError(t, err)
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()
		_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
		_ = serverConn.SetDeadline(time.Now().Add(5 * time.Second))
		go func() {
			_ = tls.Server(serverConn, &tls.Config{Certificates: []tls.Certificate{serverCertificate.certificate}}).Handshake()
		}()
		_, err = ClientHandshake(context.Background(), clientConn, config)
		return err
	}
	require.NoError(t, handshake(serverCertificate.publicKeyPin))
	require.Error(t, handshake(otherCertificate.publicKeyPin))
}

func TestECHRetryConfigSurvivesWithoutDNSLifetime(t *testing.T) {
	dnsRouter := &echTestDNSRouter{config: []byte("stale ECH config")}
	config := &ECHClientConfig{
		config:    &echTestConfig{serverName: "public.example"},
		dnsRouter: dnsRouter,
		dynamic:   true,
	}
	require.True(t, setECHRetryConfig(config, []byte("retry ECH config")))
	for range 3 {
		generation, err := config.configForHandshake(context.Background())
		require.NoError(t, err)
		require.Equal(t, "retry ECH config", string(generation.ECHConfigList()))
	}
	require.Zero(t, dnsRouter.queries.Load())
}
