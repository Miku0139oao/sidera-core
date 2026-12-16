package tls

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	"github.com/stretchr/testify/require"
)

func TestSTDServerClientCertificatePublicKeySHA256RequiredByDefault(t *testing.T) {
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	pinnedCertificate := generateTestTLSCertificate(t, "pinned.example.com")
	otherCertificate := generateTestTLSCertificate(t, "other.example.com")
	options := option.InboundTLSOptions{
		Enabled:                          true,
		Certificate:                      badoption.Listable[string](serverCertificate.certPEM),
		Key:                              badoption.Listable[string](serverCertificate.keyPEM),
		ClientCertificatePublicKeySHA256: badoption.Listable[[]byte]{pinnedCertificate.publicKeyPin},
	}
	serverConfig, err := NewSTDServer(context.Background(), nil, options)
	require.NoError(t, err)

	t.Run("without certificate", func(t *testing.T) {
		serverErr, _ := handshakeWithSTDServer(t, serverConfig, newTestTLSClientConfig(t, nil))
		require.Error(t, serverErr)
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

func TestSTDServerClientAuthenticationConflict(t *testing.T) {
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	clientCertificate := generateTestTLSCertificate(t, "client.example.com")
	options := option.InboundTLSOptions{
		Enabled:                          true,
		Certificate:                      badoption.Listable[string](serverCertificate.certPEM),
		Key:                              badoption.Listable[string](serverCertificate.keyPEM),
		ClientCertificate:                badoption.Listable[string](clientCertificate.certPEM),
		ClientCertificatePublicKeySHA256: badoption.Listable[[]byte]{clientCertificate.publicKeyPin},
	}
	_, err := NewSTDServer(context.Background(), nil, options)
	require.ErrorContains(t, err, "client_certificate_public_key_sha256 is conflict")
}

func TestSTDServerCertificateUpdatedConcurrentReload(t *testing.T) {
	serverCertificate := generateTestTLSCertificate(t, "example.com")
	directory := t.TempDir()
	certificatePath := filepath.Join(directory, "cert.pem")
	keyPath := filepath.Join(directory, "key.pem")
	require.NoError(t, os.WriteFile(certificatePath, []byte(serverCertificate.certPEM[0]), 0o600))
	require.NoError(t, os.WriteFile(keyPath, []byte(serverCertificate.keyPEM[0]), 0o600))
	options := option.InboundTLSOptions{
		Enabled:         true,
		CertificatePath: certificatePath,
		KeyPath:         keyPath,
	}
	serverConfig, err := NewSTDServer(context.Background(), logger.NOP(), options)
	require.NoError(t, err)
	stdServerConfig, isSTD := serverConfig.(*STDServerConfig)
	require.True(t, isSTD)

	var waitGroup sync.WaitGroup
	reloadErrors := make(chan error, 32)
	for i := 0; i < 8; i++ {
		waitGroup.Add(2)
		go func() {
			defer waitGroup.Done()
			reloadErrors <- stdServerConfig.certificateUpdated(certificatePath)
		}()
		go func() {
			defer waitGroup.Done()
			reloadErrors <- stdServerConfig.certificateUpdated(keyPath)
		}()
	}
	waitGroup.Wait()
	close(reloadErrors)
	for reloadErr := range reloadErrors {
		require.NoError(t, reloadErr)
	}
}
