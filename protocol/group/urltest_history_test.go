package group

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/adapter/outbound"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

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
	group := &URLTestGroup{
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
	require.Nil(t, history.LoadURLTestHistory("real"))
	require.NotNil(t, history.LoadURLTestHistory("other"))
	require.Equal(t, "other", urlTest.group.selected(N.NetworkTCP).Tag())
}
