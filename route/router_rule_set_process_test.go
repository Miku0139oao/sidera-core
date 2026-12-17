package route

import (
	"context"
	"sync"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	slog "github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/x/list"

	"github.com/stretchr/testify/require"
	"go4.org/netipx"
)

type processRuleTrackingRuleSet struct {
	access    sync.Mutex
	metadata  adapter.RuleSetMetadata
	callbacks []adapter.RuleSetUpdateCallback
}

func (s *processRuleTrackingRuleSet) Name() string { return "tracking" }

func (s *processRuleTrackingRuleSet) StartContext(context.Context, *adapter.HTTPStartContext) error {
	return nil
}

func (s *processRuleTrackingRuleSet) Metadata() adapter.RuleSetMetadata {
	s.access.Lock()
	defer s.access.Unlock()
	return s.metadata
}

func (s *processRuleTrackingRuleSet) ExtractIPSet() []*netipx.IPSet { return nil }

func (s *processRuleTrackingRuleSet) IncRef() {}

func (s *processRuleTrackingRuleSet) DecRef() {}

func (s *processRuleTrackingRuleSet) Cleanup() {}

func (s *processRuleTrackingRuleSet) RegisterCallback(callback adapter.RuleSetUpdateCallback) *list.Element[adapter.RuleSetUpdateCallback] {
	s.access.Lock()
	defer s.access.Unlock()
	s.callbacks = append(s.callbacks, callback)
	return nil
}

func (s *processRuleTrackingRuleSet) UnregisterCallback(*list.Element[adapter.RuleSetUpdateCallback]) {
}

func (s *processRuleTrackingRuleSet) Close() error { return nil }

func (s *processRuleTrackingRuleSet) Match(*adapter.InboundContext) bool { return false }

func (s *processRuleTrackingRuleSet) String() string { return "tracking" }

func (s *processRuleTrackingRuleSet) registeredCallbackCount() int {
	s.access.Lock()
	defer s.access.Unlock()
	return len(s.callbacks)
}

func (s *processRuleTrackingRuleSet) setContainsProcessRule(contains bool) {
	s.access.Lock()
	s.metadata.ContainsProcessRule = contains
	callbacks := make([]adapter.RuleSetUpdateCallback, len(s.callbacks))
	copy(callbacks, s.callbacks)
	s.access.Unlock()
	for _, callback := range callbacks {
		callback(s)
	}
}

type processRuleTrackingNetwork struct {
	adapter.NetworkManager
}

func (processRuleTrackingNetwork) Initialize([]adapter.RuleSet) {}

type processRuleTrackingPlatform struct {
	adapter.PlatformInterface
}

func (processRuleTrackingPlatform) UsePlatformConnectionOwnerFinder() bool { return true }

func TestRouterStartTracksRuleSetProcessRules(t *testing.T) {
	t.Parallel()

	ruleSet := &processRuleTrackingRuleSet{}
	router := &Router{
		ctx:                 context.Background(),
		logger:              slog.NewNOPFactory().Logger(),
		ruleSets:            []adapter.RuleSet{ruleSet},
		hasUpdatableRuleSet: true,
		network:             processRuleTrackingNetwork{},
		platformInterface:   processRuleTrackingPlatform{},
	}
	require.NoError(t, router.Start(adapter.StartStateStart))
	require.NotNil(t, router.processSearcher)
	require.False(t, router.NeedFindProcess())
	require.Equal(t, 1, ruleSet.registeredCallbackCount())

	ruleSet.setContainsProcessRule(true)
	require.True(t, router.NeedFindProcess())

	ruleSet.setContainsProcessRule(false)
	require.False(t, router.NeedFindProcess())

	require.NoError(t, router.Close())
}

func TestRouterStartSkipsProcessSearcherForInlineRuleSets(t *testing.T) {
	t.Parallel()

	ruleSet := &processRuleTrackingRuleSet{}
	router := &Router{
		ctx:               context.Background(),
		logger:            slog.NewNOPFactory().Logger(),
		ruleSets:          []adapter.RuleSet{ruleSet},
		network:           processRuleTrackingNetwork{},
		platformInterface: processRuleTrackingPlatform{},
	}
	require.NoError(t, router.Start(adapter.StartStateStart))
	require.Nil(t, router.processSearcher)
	require.False(t, router.NeedFindProcess())
	require.Equal(t, 1, ruleSet.registeredCallbackCount())
	require.NoError(t, router.Close())
}

func TestRouterInitializeTracksUpdatableRuleSets(t *testing.T) {
	t.Parallel()

	inlineOptions := option.RuleSet{
		Type: C.RuleSetTypeInline,
		Tag:  []string{"inline-test"},
		InlineOptions: option.PlainRuleSet{
			Rules: []option.HeadlessRule{
				{
					Type: C.RuleTypeDefault,
					DefaultOptions: option.DefaultHeadlessRule{
						Network: badoption.Listable[string]{"udp"},
					},
				},
			},
		},
	}
	remoteOptions := option.RuleSet{
		Type: C.RuleSetTypeRemote,
		Tag:  []string{"remote-test"},
		RemoteOptions: option.RemoteRuleSet{
			URL: "https://example.invalid/rule-set.json",
		},
	}

	inlineRouter := &Router{
		ctx:        context.Background(),
		logger:     slog.NewNOPFactory().Logger(),
		ruleSetMap: make(map[string]adapter.RuleSet),
	}
	require.NoError(t, inlineRouter.Initialize(nil, []option.RuleSet{inlineOptions}))
	require.False(t, inlineRouter.hasUpdatableRuleSet)

	remoteRouter := &Router{
		ctx:        context.Background(),
		logger:     slog.NewNOPFactory().Logger(),
		ruleSetMap: make(map[string]adapter.RuleSet),
	}
	require.NoError(t, remoteRouter.Initialize(nil, []option.RuleSet{remoteOptions}))
	require.True(t, remoteRouter.hasUpdatableRuleSet)
}
