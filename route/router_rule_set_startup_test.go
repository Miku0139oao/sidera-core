package route

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	slog "github.com/Miku0139oao/sidera-core/log"
	R "github.com/Miku0139oao/sidera-core/route/rule"
	"github.com/sagernet/sing/common/x/list"

	"github.com/stretchr/testify/require"
	"go4.org/netipx"
)

type ruleSetStartupRuleSet struct {
	refs    atomic.Int32
	matches atomic.Bool
}

func (s *ruleSetStartupRuleSet) Name() string { return "startup" }
func (s *ruleSetStartupRuleSet) StartContext(context.Context, *adapter.HTTPStartContext) error {
	return nil
}

func (s *ruleSetStartupRuleSet) Metadata() adapter.RuleSetMetadata { return adapter.RuleSetMetadata{} }

func (s *ruleSetStartupRuleSet) ExtractIPSet() []*netipx.IPSet { return nil }

func (s *ruleSetStartupRuleSet) IncRef() { s.refs.Add(1) }

func (s *ruleSetStartupRuleSet) DecRef()  { s.refs.Add(-1) }
func (s *ruleSetStartupRuleSet) Cleanup() {}
func (s *ruleSetStartupRuleSet) RegisterCallback(adapter.RuleSetUpdateCallback) *list.Element[adapter.RuleSetUpdateCallback] {
	return nil
}
func (s *ruleSetStartupRuleSet) UnregisterCallback(*list.Element[adapter.RuleSetUpdateCallback]) {}
func (s *ruleSetStartupRuleSet) Close() error                                                    { return nil }

func (s *ruleSetStartupRuleSet) Match(*adapter.InboundContext) bool { return s.matches.Load() }

func (s *ruleSetStartupRuleSet) String() string { return "startup" }

type ruleSetStartupRule struct {
	item *R.RuleSetItem
}

func (r *ruleSetStartupRule) Match(metadata *adapter.InboundContext) bool {
	return r.item.Match(metadata)
}

func (r *ruleSetStartupRule) String() string             { return "rule-set-startup" }
func (r *ruleSetStartupRule) Type() string               { return "rule-set-startup" }
func (r *ruleSetStartupRule) Action() adapter.RuleAction { return nil }
func (r *ruleSetStartupRule) Start() error               { return r.item.Start() }
func (r *ruleSetStartupRule) Close() error               { return r.item.Close() }

func TestRouterStartsRuleSetRulesInStartStateStart(t *testing.T) {
	t.Parallel()
	ruleSet := &ruleSetStartupRuleSet{}
	ruleSet.matches.Store(true)
	router := &Router{
		ctx:               context.Background(),
		logger:            slog.NewNOPFactory().Logger(),
		ruleSetMap:        map[string]adapter.RuleSet{"startup": ruleSet},
		ruleSets:          []adapter.RuleSet{ruleSet},
		network:           processRuleTrackingNetwork{},
		platformInterface: processRuleTrackingPlatform{},
	}
	rule := &ruleSetStartupRule{item: R.NewRuleSetItem(router, []string{"startup"}, false, false)}
	router.rules = []adapter.Rule{rule}
	require.NoError(t, router.Start(adapter.StartStateStart))
	require.EqualValues(t, 1, ruleSet.refs.Load())
	require.True(t, rule.Match(&adapter.InboundContext{}))
	require.NoError(t, router.Start(adapter.StartStatePostStart))
	require.EqualValues(t, 1, ruleSet.refs.Load())
	require.True(t, rule.Match(&adapter.InboundContext{}))
	require.NoError(t, router.Start(adapter.StartStateStarted))
	require.NoError(t, router.Close())
	require.Zero(t, ruleSet.refs.Load())
}
