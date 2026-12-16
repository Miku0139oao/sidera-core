package dns

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"

	"github.com/stretchr/testify/require"
)

type fakeIPDNSTransport struct {
	fakeDNSTransport
}

func (t *fakeIPDNSTransport) Type() string {
	return C.DNSTypeFakeIP
}

func newValidateRulesTestRouter(t *testing.T) *Router {
	t.Helper()
	transportMap := map[string]adapter.DNSTransport{
		"remote": &fakeDNSTransport{tag: "remote"},
		"fake":   &fakeIPDNSTransport{fakeDNSTransport{tag: "fake"}},
	}
	return &Router{
		ctx:    context.Background(),
		logger: log.NewNOPFactory().Logger(),
		transport: &fakeDNSTransportManager{
			transports: transportMap,
		},
		client: NewClient(ClientOptions{
			Context:      context.Background(),
			DisableCache: true,
			Logger:       log.NewNOPFactory().Logger(),
		}),
	}
}

func TestDNSRuleActionServerValidation(t *testing.T) {
	t.Parallel()
	t.Run("unknown route server", func(t *testing.T) {
		t.Parallel()
		err := newValidateRulesTestRouter(t).Initialize([]option.DNSRule{routeRule("missing", false)})
		require.ErrorContains(t, err, "dns rule[0]: server not found: missing")
	})
	t.Run("unknown evaluate server", func(t *testing.T) {
		t.Parallel()
		err := newValidateRulesTestRouter(t).Initialize([]option.DNSRule{evaluateRule("missing", "tag", false)})
		require.ErrorContains(t, err, "dns rule[0]: server not found: missing")
	})
	t.Run("evaluate fakeip server", func(t *testing.T) {
		t.Parallel()
		err := newValidateRulesTestRouter(t).Initialize([]option.DNSRule{evaluateRule("fake", "tag", false)})
		require.ErrorContains(t, err, "dns rule[0]: evaluate action cannot use fakeip server: fake")
	})
	t.Run("implicit local server", func(t *testing.T) {
		t.Parallel()
		err := newValidateRulesTestRouter(t).Initialize([]option.DNSRule{routeRule("local", false)})
		require.NoError(t, err)
	})
	t.Run("existing server", func(t *testing.T) {
		t.Parallel()
		err := newValidateRulesTestRouter(t).Initialize([]option.DNSRule{
			routeRule("remote", false),
			evaluateRule("remote", "tag", false),
		})
		require.NoError(t, err)
	})
}
