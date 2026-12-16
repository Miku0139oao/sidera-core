//go:build with_utls

package tls

import (
	"net"
	"testing"

	utls "github.com/metacubex/utls"
	"github.com/stretchr/testify/require"
)

type alpsExtensionSummary struct {
	alpnProtocols   []string
	hasLegacyALPS   bool
	legacyProtocols []string
	hasNewALPS      bool
	newProtocols    []string
}

func newUTLSALPSTestWrapper(t *testing.T, id utls.ClientHelloID, nextProtocols []string) *utlsALPNWrapper {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	uConn := utls.UClient(clientConn, &utls.Config{
		ServerName:         "example.com",
		InsecureSkipVerify: true, //nolint:gosec
	}, id)
	return &utlsALPNWrapper{utlsConnWrapper{uConn}, nextProtocols}
}

func summarizeALPSExtensions(wrapper *utlsALPNWrapper) alpsExtensionSummary {
	var summary alpsExtensionSummary
	for _, extension := range wrapper.Extensions {
		switch extension := extension.(type) {
		case *utls.ALPNExtension:
			summary.alpnProtocols = extension.AlpnProtocols
		case *utls.ApplicationSettingsExtension:
			summary.hasLegacyALPS = true
			summary.legacyProtocols = extension.SupportedProtocols
		case *utls.ApplicationSettingsExtensionNew:
			summary.hasNewALPS = true
			summary.newProtocols = extension.SupportedProtocols
		}
	}
	return summary
}

func TestUTLSALPNWrapperTrimsALPS(t *testing.T) {
	t.Run("chrome auto http/1.1 only", func(t *testing.T) {
		wrapper := newUTLSALPSTestWrapper(t, utls.HelloChrome_Auto, []string{"http/1.1"})
		require.NoError(t, wrapper.applyNextProtos())
		summary := summarizeALPSExtensions(wrapper)
		require.Equal(t, []string{"http/1.1"}, summary.alpnProtocols)
		require.False(t, summary.hasLegacyALPS)
		require.False(t, summary.hasNewALPS)
	})

	t.Run("chrome auto h2 and http/1.1", func(t *testing.T) {
		wrapper := newUTLSALPSTestWrapper(t, utls.HelloChrome_Auto, []string{"h2", "http/1.1"})
		require.NoError(t, wrapper.applyNextProtos())
		summary := summarizeALPSExtensions(wrapper)
		require.Equal(t, []string{"h2", "http/1.1"}, summary.alpnProtocols)
		require.True(t, summary.hasNewALPS)
		require.Equal(t, []string{"h2"}, summary.newProtocols)
	})

	t.Run("chrome auto h3 only", func(t *testing.T) {
		wrapper := newUTLSALPSTestWrapper(t, utls.HelloChrome_Auto, []string{"h3"})
		require.NoError(t, wrapper.applyNextProtos())
		summary := summarizeALPSExtensions(wrapper)
		require.Equal(t, []string{"h3"}, summary.alpnProtocols)
		require.False(t, summary.hasLegacyALPS)
		require.False(t, summary.hasNewALPS)
	})

	t.Run("chrome 120 http/1.1 only", func(t *testing.T) {
		wrapper := newUTLSALPSTestWrapper(t, utls.HelloChrome_120, []string{"http/1.1"})
		require.NoError(t, wrapper.applyNextProtos())
		summary := summarizeALPSExtensions(wrapper)
		require.Equal(t, []string{"http/1.1"}, summary.alpnProtocols)
		require.False(t, summary.hasLegacyALPS)
		require.False(t, summary.hasNewALPS)
	})

	t.Run("chrome 120 h2 and http/1.1", func(t *testing.T) {
		wrapper := newUTLSALPSTestWrapper(t, utls.HelloChrome_120, []string{"http/1.1", "h2"})
		require.NoError(t, wrapper.applyNextProtos())
		summary := summarizeALPSExtensions(wrapper)
		require.Equal(t, []string{"http/1.1", "h2"}, summary.alpnProtocols)
		require.True(t, summary.hasLegacyALPS)
		require.Equal(t, []string{"h2"}, summary.legacyProtocols)
	})
}
