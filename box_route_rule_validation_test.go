package box_test

import (
	"context"
	"testing"

	box "github.com/Miku0139oao/sidera-core"
	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/endpoint"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/include"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"

	"github.com/stretchr/testify/require"
)

type routeValidationTestEndpoint struct {
	adapter.Outbound
	tag string
}

func (e *routeValidationTestEndpoint) Type() string                   { return "stub-endpoint" }
func (e *routeValidationTestEndpoint) Tag() string                    { return e.tag }
func (e *routeValidationTestEndpoint) Network() []string              { return nil }
func (e *routeValidationTestEndpoint) Dependencies() []string         { return nil }
func (e *routeValidationTestEndpoint) Start(adapter.StartStage) error { return nil }
func (e *routeValidationTestEndpoint) Close() error                   { return nil }

func routeValidationRule(outbound string) option.Rule {
	return option.Rule{
		Type: C.RuleTypeDefault,
		DefaultOptions: option.DefaultRule{
			RawDefaultRule: option.RawDefaultRule{
				Domain: badoption.Listable[string]{"example.com"},
			},
			RuleAction: option.RuleAction{
				Action:       C.RuleActionTypeRoute,
				RouteOptions: option.RouteActionOptions{Outbound: outbound},
			},
		},
	}
}

func newRouteValidationBox(t *testing.T, options option.Options, endpointRegistry *endpoint.Registry) (*box.Box, error) {
	t.Helper()
	if endpointRegistry == nil {
		endpointRegistry = include.EndpointRegistry()
	}
	ctx := box.Context(
		context.Background(),
		include.InboundRegistry(),
		include.OutboundRegistry(),
		endpointRegistry,
		include.DNSTransportRegistry(),
		include.ServiceRegistry(),
		include.CertificateProviderRegistry(),
	)
	return box.New(box.Options{Context: ctx, Options: options})
}

func TestBoxNewRejectsUnknownRouteRuleOutbound(t *testing.T) {
	_, err := newRouteValidationBox(t, option.Options{
		Route: &option.RouteOptions{Rules: []option.Rule{routeValidationRule("does-not-exist")}},
	}, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "initialize router")
	require.ErrorContains(t, err, "rule[0]: outbound not found: does-not-exist")
}

func TestBoxNewRejectsRouteRuleWithoutOutbound(t *testing.T) {
	_, err := newRouteValidationBox(t, option.Options{
		Route: &option.RouteOptions{Rules: []option.Rule{routeValidationRule("")}},
	}, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "missing outbound field")
}

func TestBoxNewAcceptsRuleUsingImplicitDirectOutbound(t *testing.T) {
	instance, err := newRouteValidationBox(t, option.Options{
		Route: &option.RouteOptions{Rules: []option.Rule{routeValidationRule("direct")}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, instance.Start())
	require.NoError(t, instance.Close())
}

func TestBoxNewAcceptsRuleUsingConfiguredOutbound(t *testing.T) {
	instance, err := newRouteValidationBox(t, option.Options{
		Outbounds: []option.Outbound{{Type: C.TypeDirect, Tag: "proxy", Options: &option.DirectOutboundOptions{}}},
		Route:     &option.RouteOptions{Rules: []option.Rule{routeValidationRule("proxy")}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, instance.Start())
	require.NoError(t, instance.Close())
}

func TestBoxNewAcceptsRuleUsingEndpointTag(t *testing.T) {
	endpointRegistry := endpoint.NewRegistry()
	endpoint.Register[option.StubOptions](endpointRegistry, "stub-endpoint", func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ option.StubOptions) (adapter.Endpoint, error) {
		return &routeValidationTestEndpoint{tag: tag}, nil
	})
	instance, err := newRouteValidationBox(t, option.Options{
		Endpoints: []option.Endpoint{{Type: "stub-endpoint", Tag: "ep", Options: &option.StubOptions{}}},
		Route:     &option.RouteOptions{Rules: []option.Rule{routeValidationRule("ep")}},
	}, endpointRegistry)
	require.NoError(t, err)
	require.NoError(t, instance.Start())
	require.NoError(t, instance.Close())
}
