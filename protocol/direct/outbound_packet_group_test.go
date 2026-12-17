package direct

import (
	"context"
	"net/netip"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/interrupt"
	"github.com/Miku0139oao/sidera-core/common/iponly"
	"github.com/Miku0139oao/sidera-core/common/urltest"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/Miku0139oao/sidera-core/protocol/group"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

type stubOutboundManager struct {
	adapter.OutboundManager
	outbound adapter.Outbound
}

func (m *stubOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	if tag != m.outbound.Tag() {
		return nil, false
	}
	return m.outbound, true
}

func newGroupTestContext(selectedOutbound adapter.Outbound) context.Context {
	ctx := service.ContextWith[adapter.OutboundManager](context.Background(), &stubOutboundManager{outbound: selectedOutbound})
	return service.ContextWithPtr(ctx, urltest.NewHistoryStorage())
}

func newDirectSelectorUnderTest(t *testing.T, ctx context.Context) adapter.Outbound {
	t.Helper()
	selectorOutbound, err := group.NewSelector(ctx, nil, logger.NOP(), "proxy", option.SelectorOutboundOptions{Outbounds: []string{"direct"}})
	require.NoError(t, err)
	selector, loaded := selectorOutbound.(*group.Selector)
	require.True(t, loaded)
	require.NoError(t, selector.Start())
	return selectorOutbound
}

func newDirectURLTestUnderTest(t *testing.T, ctx context.Context) adapter.Outbound {
	t.Helper()
	urlTestOutbound, err := group.NewURLTest(ctx, nil, logger.NOP(), "auto", option.URLTestOutboundOptions{Outbounds: []string{"direct"}})
	require.NoError(t, err)
	urlTest, loaded := urlTestOutbound.(*group.URLTest)
	require.True(t, loaded)
	require.NoError(t, urlTest.Start())
	return urlTestOutbound
}

func TestDirectListenPacketThroughGroupDropsUnresolvedDomain(t *testing.T) {
	t.Parallel()
	destination := M.ParseSocksaddr("example.com:53")
	otherDestination := M.ParseSocksaddr("second-domain.example:53")
	ipDestination := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.9"), 53)
	tests := []struct {
		name     string
		newGroup func(t *testing.T, ctx context.Context) adapter.Outbound
	}{
		{
			name:     "selector",
			newGroup: newDirectSelectorUnderTest,
		},
		{
			name:     "urltest",
			newGroup: newDirectURLTestUnderTest,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			destinationAddress := netip.MustParseAddr("127.0.0.1")
			recorder := &recordingPacketConn{}
			stub := &stubPacketResolveDialer{conn: recorder, destination: destinationAddress}
			directOutbound := newTestPacketOutbound(t, stub)
			ctx := newGroupTestContext(directOutbound)
			groupOutbound := testCase.newGroup(t, ctx)

			packetConn, err := groupOutbound.ListenPacket(ctx, destination)
			require.NoError(t, err)
			require.NotNil(t, packetConn)
			require.NotSame(t, recorder, packetConn)
			_, isInterrupt := packetConn.(*interrupt.PacketConn)
			require.True(t, isInterrupt)
			_, wrappedIPOnly := common.Cast[*iponly.PacketConn](packetConn)
			require.True(t, wrappedIPOnly)
			require.True(t, stub.listenPacketWithDestinationUsed)
			require.False(t, stub.listenPacketCalled)
			netPacketConn := requirePacketConn(t, packetConn)

			firstPayload := newTestPacketBuffer(t, "first-domain")
			require.NoError(t, netPacketConn.WritePacket(firstPayload, destination))
			require.Len(t, recorder.writePacketCalls, 1)
			require.Equal(t, []byte("first-domain"), recorder.writePacketCalls[0].payload)
			require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), recorder.writePacketCalls[0].destination)
			requirePacketBufferReleased(t, firstPayload)

			secondPayload := newTestPacketBuffer(t, "second-domain")
			require.NoError(t, netPacketConn.WritePacket(secondPayload, otherDestination))
			require.Len(t, recorder.writePacketCalls, 1)
			require.Equal(t, []byte("first-domain"), recorder.writePacketCalls[0].payload)
			requirePacketBufferReleased(t, secondPayload)

			thirdPayload := newTestPacketBuffer(t, "third-domain")
			require.NoError(t, netPacketConn.WritePacket(thirdPayload, destination))
			require.Len(t, recorder.writePacketCalls, 2)
			require.Equal(t, []byte("third-domain"), recorder.writePacketCalls[1].payload)
			require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), recorder.writePacketCalls[1].destination)
			requirePacketBufferReleased(t, thirdPayload)

			n, err := packetConn.WriteTo([]byte("first-address"), destination)
			require.NoError(t, err)
			require.Equal(t, len("first-address"), n)
			require.Len(t, recorder.writeToCalls, 1)
			require.Equal(t, []byte("first-address"), recorder.writeToCalls[0].payload)
			require.Equal(t, M.SocksaddrFrom(destinationAddress, 53), M.SocksaddrFromNet(recorder.writeToCalls[0].addr))

			n, err = packetConn.WriteTo([]byte("second-address"), otherDestination)
			require.NoError(t, err)
			require.Equal(t, len("second-address"), n)
			require.Len(t, recorder.writeToCalls, 1)

			ipPayload := newTestPacketBuffer(t, "ip-destination")
			require.NoError(t, netPacketConn.WritePacket(ipPayload, ipDestination))
			require.Len(t, recorder.writePacketCalls, 3)
			require.Equal(t, []byte("ip-destination"), recorder.writePacketCalls[2].payload)
			require.Equal(t, ipDestination, recorder.writePacketCalls[2].destination)
			requirePacketBufferReleased(t, ipPayload)
		})
	}
}
