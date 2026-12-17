package tls

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type alpnTestCertificateProvider struct {
	adapter.CertificateProviderService
	certificate *tls.Certificate
	nextProtos  []string
}

func (p *alpnTestCertificateProvider) GetCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return p.certificate, nil
}

func (p *alpnTestCertificateProvider) GetACMENextProtos() []string {
	return p.nextProtos
}

type alpnTestProviderManager struct {
	adapter.CertificateProviderManager
	provider adapter.CertificateProviderService
}

func (m *alpnTestProviderManager) Get(tag string) (adapter.CertificateProviderService, bool) {
	if tag == "test" {
		return m.provider, true
	}
	return nil, false
}

func newALPNTestServer(t *testing.T, nextProtos []string) ServerConfig {
	t.Helper()
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	provider := &alpnTestCertificateProvider{
		certificate: &serverCertificate.certificate,
		nextProtos:  nextProtos,
	}
	ctx := service.ContextWith[adapter.CertificateProviderManager](context.Background(), &alpnTestProviderManager{
		provider: provider,
	})
	serverConfig, err := NewSTDServer(ctx, logger.NOP(), option.InboundTLSOptions{
		Enabled:             true,
		CertificateProvider: &option.CertificateProviderOptions{Tag: "test"},
	})
	require.NoError(t, err)
	require.NoError(t, serverConfig.Start())
	t.Cleanup(func() {
		_ = serverConfig.Close()
	})
	return serverConfig
}

func handshakeSTDServerWithALPN(t *testing.T, serverConfig ServerConfig, serverName string, nextProtos []string) (clientProtocol string, serverErr error, clientErr error) {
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
	clientTLSConn := tls.Client(clientConn, &tls.Config{
		ServerName:         serverName,
		InsecureSkipVerify: true, //nolint:gosec
		NextProtos:         nextProtos,
	})
	clientErr = clientTLSConn.Handshake()
	if clientErr == nil {
		clientProtocol = clientTLSConn.ConnectionState().NegotiatedProtocol
	}
	serverErr = <-serverResult
	return clientProtocol, serverErr, clientErr
}

func TestSTDServerACMEALPNNegotiation(t *testing.T) {
	const acmeNextProto = "acme-tls/1"
	serverConfig := newALPNTestServer(t, []string{acmeNextProto})
	stdServerConfig, isSTD := serverConfig.(*STDServerConfig)
	require.True(t, isSTD)
	require.Empty(t, stdServerConfig.NextProtos())

	baseConfig := stdServerConfig.config
	getConfig := func(serverName string, supportedProtos []string) *tls.Config {
		t.Helper()
		config, err := baseConfig.GetConfigForClient(&tls.ClientHelloInfo{
			ServerName:      serverName,
			SupportedProtos: supportedProtos,
		})
		require.NoError(t, err)
		require.NotNil(t, config)
		return config
	}

	t.Run("validation client hello", func(t *testing.T) {
		config := getConfig("example.com", []string{acmeNextProto})
		require.NotSame(t, baseConfig, config)
		require.Equal(t, []string{acmeNextProto}, config.NextProtos)
		require.Empty(t, baseConfig.NextProtos)
	})

	t.Run("missing server name", func(t *testing.T) {
		config := getConfig("", []string{acmeNextProto})
		require.Same(t, baseConfig, config)
		require.Empty(t, config.NextProtos)
	})

	t.Run("other ALPN", func(t *testing.T) {
		config := getConfig("example.com", []string{"h2"})
		require.Same(t, baseConfig, config)
		require.Empty(t, config.NextProtos)
	})

	t.Run("handshake h2 without ALPN configured", func(t *testing.T) {
		clientProtocol, serverErr, clientErr := handshakeSTDServerWithALPN(t, serverConfig, "example.com", []string{"h2"})
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
		require.Empty(t, clientProtocol)
	})

	t.Run("handshake acme-tls/1", func(t *testing.T) {
		clientProtocol, serverErr, clientErr := handshakeSTDServerWithALPN(t, serverConfig, "example.com", []string{acmeNextProto})
		require.NoError(t, clientErr)
		require.NoError(t, serverErr)
		require.Equal(t, acmeNextProto, clientProtocol)
	})

	t.Run("next protos copy semantics", func(t *testing.T) {
		nextProtos := []string{"h2"}
		stdServerConfig.SetNextProtos(nextProtos)
		nextProtos[0] = "changed"
		require.Equal(t, []string{"h2"}, stdServerConfig.NextProtos())
		returned := stdServerConfig.NextProtos()
		returned[0] = "changed"
		require.Equal(t, []string{"h2"}, stdServerConfig.NextProtos())
	})
}
