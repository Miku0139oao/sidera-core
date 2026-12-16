package option

import (
	"context"
	"testing"

	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/sagernet/sing/common/json"

	"github.com/stretchr/testify/require"
)

func TestDNSRuleActionRespondUnmarshalJSON(t *testing.T) {
	t.Parallel()

	var action DNSRuleAction
	err := json.UnmarshalContext(context.Background(), []byte(`{"action":"respond"}`), &action)
	require.NoError(t, err)
	require.Equal(t, C.RuleActionTypeRespond, action.Action)
	require.Equal(t, DNSRouteActionOptions{}, action.RouteOptions)
}

func TestDNSRuleActionRespondRejectsUnknownFields(t *testing.T) {
	t.Parallel()

	var action DNSRuleAction
	err := json.UnmarshalContext(context.Background(), []byte(`{"action":"respond","disable_cache":true}`), &action)
	require.ErrorContains(t, err, "unknown field")
}

func TestRuleActionDirectUnmarshalJSONRejected(t *testing.T) {
	t.Parallel()

	var action RuleAction
	err := json.UnmarshalContext(context.Background(), []byte(`{"action":"direct"}`), &action)
	require.ErrorContains(t, err, "unknown rule action: direct")
}
