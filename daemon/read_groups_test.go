package daemon

import (
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/urltest"
)

type readGroupsTestOutbound struct {
	adapter.Outbound
	tag          string
	outboundType string
}

func (o *readGroupsTestOutbound) Type() string { return o.outboundType }
func (o *readGroupsTestOutbound) Tag() string  { return o.tag }

type readGroupsTestGroup struct {
	adapter.OutboundGroup
	tag       string
	groupType string
	now       string
	all       []string
}

func (g *readGroupsTestGroup) Type() string { return g.groupType }
func (g *readGroupsTestGroup) Tag() string  { return g.tag }
func (g *readGroupsTestGroup) Now() string  { return g.now }
func (g *readGroupsTestGroup) All() []string {
	return g.all
}

type readGroupsTestOutboundManager struct {
	adapter.OutboundManager
	groups []adapter.Outbound
	byTag  map[string]adapter.Outbound
}

func (m *readGroupsTestOutboundManager) Outbounds() []adapter.Outbound {
	return m.groups
}

func (m *readGroupsTestOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	outbound, loaded := m.byTag[tag]
	return outbound, loaded
}

func TestReadGroupsKeepsSingleItemGroups(t *testing.T) {
	singleItemGroup := &readGroupsTestGroup{
		tag:       "selector-single",
		groupType: "Selector",
		now:       "direct",
		all:       []string{"direct"},
	}
	twoItemGroup := &readGroupsTestGroup{
		tag:       "url-test-two",
		groupType: "URLTest",
		now:       "direct",
		all:       []string{"direct", "proxy"},
	}
	emptyGroup := &readGroupsTestGroup{
		tag:       "selector-empty",
		groupType: "Selector",
		all:       []string{"missing"},
	}
	direct := &readGroupsTestOutbound{tag: "direct", outboundType: "Direct"}
	proxy := &readGroupsTestOutbound{tag: "proxy", outboundType: "Vless"}
	instance := &Instance{
		urlTestHistoryStorage: urltest.NewHistoryStorage(),
		outboundManager: &readGroupsTestOutboundManager{
			groups: []adapter.Outbound{singleItemGroup, twoItemGroup, emptyGroup},
			byTag: map[string]adapter.Outbound{
				"direct": direct,
				"proxy":  proxy,
			},
		},
	}
	startedService := &StartedService{instance: instance}
	groups := startedService.readGroups()
	if len(groups.Group) != 2 {
		t.Fatalf("group count = %d, want 2", len(groups.Group))
	}
	if groups.Group[0].Tag != "selector-single" || len(groups.Group[0].Items) != 1 {
		t.Fatalf("single-item group missing or wrong shape: %+v", groups.Group[0])
	}
	if groups.Group[1].Tag != "url-test-two" || len(groups.Group[1].Items) != 2 {
		t.Fatalf("two-item group missing or wrong shape: %+v", groups.Group[1])
	}
}
