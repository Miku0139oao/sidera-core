package box_test

import (
	"context"
	"testing"

	box "github.com/Miku0139oao/sidera-core"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/include"
	"github.com/Miku0139oao/sidera-core/option"

	"github.com/stretchr/testify/require"
)

func TestBoxRejectsUnknownDNSRuleServer(t *testing.T) {
	ctx := include.Context(context.Background())
	_, err := box.New(box.Options{
		Context: ctx,
		Options: option.Options{
			DNS: &option.DNSOptions{
				Rules: []option.DNSRule{{
					Type: "",
					DefaultOptions: option.DefaultDNSRule{
						DNSRuleAction: option.DNSRuleAction{
							Action: C.RuleActionTypeRoute,
							RouteOptions: option.DNSRouteActionOptions{
								Server: "missing",
							},
						},
					},
				}},
			},
		},
	})
	require.ErrorContains(t, err, "dns rule[0]: server not found: missing")
}

func TestBoxRejectsUnknownResolveServer(t *testing.T) {
	ctx := include.Context(context.Background())
	_, err := box.New(box.Options{
		Context: ctx,
		Options: option.Options{
			Route: &option.RouteOptions{
				Rules: []option.Rule{{
					Type: C.RuleTypeDefault,
					DefaultOptions: option.DefaultRule{
						RuleAction: option.RuleAction{
							Action: C.RuleActionTypeResolve,
							ResolveOptions: option.RouteActionResolve{
								Server: "missing",
							},
						},
					},
				}},
			},
		},
	})
	require.ErrorContains(t, err, "rule[0]: DNS server not found: missing")
}
