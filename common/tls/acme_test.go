//go:build with_acme

package tls

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"

	"github.com/stretchr/testify/require"
)

func TestStartACMENextProtos(t *testing.T) {
	t.Run("tls-alpn enabled", func(t *testing.T) {
		provider, err := startACME(context.Background(), logger.NOP(), option.InboundACMEOptions{
			Domain: []string{"example.com"},
		})
		require.NoError(t, err)
		require.Equal(t, []string{"acme-tls/1"}, provider.GetACMENextProtos())
	})

	t.Run("tls-alpn disabled", func(t *testing.T) {
		provider, err := startACME(context.Background(), logger.NOP(), option.InboundACMEOptions{
			Domain:                  []string{"example.com"},
			DisableTLSALPNChallenge: true,
		})
		require.NoError(t, err)
		require.Empty(t, provider.GetACMENextProtos())
	})

	t.Run("dns01 solver", func(t *testing.T) {
		provider, err := startACME(context.Background(), logger.NOP(), option.InboundACMEOptions{
			Domain:         []string{"example.com"},
			DNS01Challenge: &option.ACMEDNS01ChallengeOptions{Provider: "cloudflare"},
		})
		require.NoError(t, err)
		require.Empty(t, provider.GetACMENextProtos())
	})
}
