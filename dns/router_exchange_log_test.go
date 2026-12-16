package dns

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func newExchangeLogTestRouter(t *testing.T, rules []adapter.DNSRule, transport *fakeDNSTransport) (*Router, *bytes.Buffer) {
	t.Helper()
	var output bytes.Buffer
	factory, err := log.New(log.Options{
		Options: option.LogOptions{
			Level: "error",
		},
		DefaultWriter: &output,
	})
	require.NoError(t, err)
	router := &Router{
		ctx:    context.Background(),
		logger: factory.NewLogger("dns"),
		transport: &fakeDNSTransportManager{
			transports:       map[string]adapter.DNSTransport{transport.tag: transport},
			defaultTransport: transport,
		},
		client: NewClient(ClientOptions{
			Context:      context.Background(),
			DisableCache: true,
			Logger:       factory.NewLogger("dns-client"),
		}),
		rules: rules,
	}
	return router, &output
}

func exchangeLogTestMessage() *mDNS.Msg {
	return &mDNS.Msg{
		MsgHdr: mDNS.MsgHdr{
			Id:               1,
			RecursionDesired: true,
		},
		Question: []mDNS.Question{{
			Name:   "log.example.org.",
			Qtype:  mDNS.TypeA,
			Qclass: mDNS.ClassINET,
		}},
	}
}

func TestDNSExchangeFailureLogs(t *testing.T) {
	t.Parallel()
	t.Run("sync exchange", func(t *testing.T) {
		t.Parallel()
		transport := &fakeDNSTransport{tag: "x", exchangeErr: context.DeadlineExceeded}
		router, output := newExchangeLogTestRouter(t, raceTestRules(t, []option.DNSRule{routeRule("x", false)}), transport)
		_, err := router.Exchange(context.Background(), exchangeLogTestMessage(), adapter.DNSQueryOptions{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, strings.Count(output.String(), "exchange failed for"))
		require.Contains(t, output.String(), "log.example.org")
	})
	t.Run("async exchange", func(t *testing.T) {
		t.Parallel()
		transport := &fakeDNSTransport{tag: "x", exchangeErr: context.DeadlineExceeded}
		router, output := newExchangeLogTestRouter(t, raceTestRules(t, []option.DNSRule{routeRule("x", false)}), transport)
		result := make(chan error, 1)
		router.ExchangeAsync(context.Background(), exchangeLogTestMessage(), adapter.DNSQueryOptions{}, func(response *mDNS.Msg, err error) {
			result <- err
		})
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(time.Second):
			t.Fatal("ExchangeAsync callback not invoked")
		}
		require.Equal(t, 1, strings.Count(output.String(), "exchange failed for"))
	})
	t.Run("reject drop stays silent", func(t *testing.T) {
		t.Parallel()
		transport := &fakeDNSTransport{tag: "x"}
		rejectRule := option.DNSRule{
			Type: "",
			DefaultOptions: option.DefaultDNSRule{
				DNSRuleAction: option.DNSRuleAction{
					Action: C.RuleActionTypeReject,
					RejectOptions: option.RejectActionOptions{
						Method: C.RuleActionRejectMethodDrop,
					},
				},
			},
		}
		router, output := newExchangeLogTestRouter(t, raceTestRules(t, []option.DNSRule{rejectRule}), transport)
		_, err := router.Exchange(context.Background(), exchangeLogTestMessage(), adapter.DNSQueryOptions{})
		require.Error(t, err)
		require.Zero(t, strings.Count(output.String(), "exchange failed for"))
	})
}
