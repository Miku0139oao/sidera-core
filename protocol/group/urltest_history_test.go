package group

import (
	"context"
	"maps"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	"github.com/Miku0139oao/sidera-core/log"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type stubOutboundManager map[string]adapter.Outbound

func (m stubOutboundManager) Start(adapter.StartStage) error { return nil }
func (m stubOutboundManager) Close() error                   { return nil }
func (m stubOutboundManager) Outbounds() []adapter.Outbound  { return slices.Collect(maps.Values(m)) }
func (m stubOutboundManager) Default() adapter.Outbound      { return nil }
func (m stubOutboundManager) Remove(string) error            { return nil }

func (m stubOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	member, loaded := m[tag]
	return member, loaded
}

func (m stubOutboundManager) Create(context.Context, adapter.Router, log.ContextLogger, string, string, any) error {
	return nil
}

type dialErrorOutbound struct {
	outbound.Adapter
	dialErr error
}

func newDialErrorOutbound(tag string, dialErr error) *dialErrorOutbound {
	return &dialErrorOutbound{
		Adapter: outbound.NewAdapter("stub", tag, []string{N.NetworkTCP, N.NetworkUDP}, nil),
		dialErr: dialErr,
	}
}

func (o *dialErrorOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, o.dialErr
}

func (o *dialErrorOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, o.dialErr
}

func newURLTestForHistoryTest(history *urltest.HistoryStorage, outbounds []adapter.Outbound, selected adapter.Outbound) *URLTest {
	members := make(stubOutboundManager)
	for _, member := range outbounds {
		members[member.Tag()] = member
		if selector, isSelector := member.(*Selector); isSelector {
			maps.Copy(members, selector.outbounds)
		}
	}
	group := &URLTestGroup{
		ctx:                          context.Background(),
		outbound:                     members,
		logger:                       logger.NOP(),
		outbounds:                    outbounds,
		history:                      history,
		interruptGroup:               interrupt.NewGroup(),
		interruptExternalConnections: true,
	}
	group.selectedOutboundTCP = selected
	group.selectedOutboundUDP = selected
	return &URLTest{
		logger: logger.NOP(),
		group:  group,
	}
}

func TestURLTestDialKeepsHistoryOnCanceledError(t *testing.T) {
	history := urltest.NewHistoryStorage()
	outboundA := newDialErrorOutbound("a", context.Canceled)
	urlTest := newURLTestForHistoryTest(history, []adapter.Outbound{outboundA}, outboundA)
	history.StoreURLTestHistory("a", &adapter.URLTestHistory{Time: time.Now(), Delay: 100})
	destination := M.Socksaddr{Fqdn: "example.com", Port: 443}
	_, err := urlTest.DialContext(context.Background(), N.NetworkTCP, destination)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, history.LoadURLTestHistory("a"))
	_, err = urlTest.ListenPacket(context.Background(), destination)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, history.LoadURLTestHistory("a"))
}

func TestURLTestDialDeletesRealTagHistoryOnFailure(t *testing.T) {
	history := urltest.NewHistoryStorage()
	realOutbound := newDialErrorOutbound("real", E.New("dial failed"))
	selector := &Selector{
		Adapter:   outbound.NewAdapter("selector", "sel", []string{N.NetworkTCP, N.NetworkUDP}, nil),
		outbounds: map[string]adapter.Outbound{"real": realOutbound},
	}
	selector.selected.Store(realOutbound)
	otherOutbound := newDialErrorOutbound("other", E.New("unused"))
	urlTest := newURLTestForHistoryTest(history, []adapter.Outbound{selector, otherOutbound}, selector)
	history.StoreURLTestHistory("real", &adapter.URLTestHistory{Time: time.Now(), Delay: 100})
	history.StoreURLTestHistory("other", &adapter.URLTestHistory{Time: time.Now(), Delay: 20})
	_, err := urlTest.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{Fqdn: "example.com", Port: 443})
	require.Error(t, err)
	urlTest.group.workerGroup.Wait()
	require.Nil(t, history.LoadURLTestHistory("real"))
	require.NotNil(t, history.LoadURLTestHistory("other"))
	require.Equal(t, "other", urlTest.group.selected(N.NetworkTCP).Tag())
}
