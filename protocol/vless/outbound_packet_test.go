package vless

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/mux"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"github.com/stretchr/testify/require"
)

type rejectProbeDialer struct {
	calls atomic.Int32
	err   error
}

func (d *rejectProbeDialer) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	d.calls.Add(1)
	return nil, d.err
}

func (d *rejectProbeDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	d.calls.Add(1)
	return nil, d.err
}

func requireRejectedUDP443(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.ErrorIs(t, err, adapter.ErrPacketConnectionRejected)
	require.ErrorContains(t, err, "Xray Vision rejects UDP/443")
}

func TestVisionRejectUDP443ReturnsRejectedSentinel(t *testing.T) {
	destination := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443}
	dialErr := errors.New("stub dial failure")
	t.Run("dialer_dial", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		dialer := &vlessDialer{
			logger:                 logger.NOP(),
			dialer:                 probe,
			xrayVisionRejectUDP443: true,
		}
		_, err := dialer.DialContext(t.Context(), N.NetworkUDP, destination)
		requireRejectedUDP443(t, err)
		require.Zero(t, probe.calls.Load(), "rejected UDP/443 must not open an outbound connection")
	})
	t.Run("dialer_listen_packet", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		dialer := &vlessDialer{
			logger:                 logger.NOP(),
			dialer:                 probe,
			xrayVisionRejectUDP443: true,
		}
		_, err := dialer.ListenPacket(t.Context(), destination)
		requireRejectedUDP443(t, err)
		require.Zero(t, probe.calls.Load(), "rejected UDP/443 must not open an outbound connection")
	})
	t.Run("outbound_dial", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		outbound := &Outbound{
			logger:                 logger.NOP(),
			dialer:                 probe,
			xrayVisionRejectUDP443: true,
		}
		_, err := outbound.DialContext(t.Context(), N.NetworkUDP, destination)
		requireRejectedUDP443(t, err)
		require.Zero(t, probe.calls.Load(), "rejected UDP/443 must not open an outbound connection")
	})
	t.Run("outbound_listen_packet", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		outbound := &Outbound{
			logger:                 logger.NOP(),
			dialer:                 probe,
			xrayVisionRejectUDP443: true,
		}
		_, err := outbound.ListenPacket(t.Context(), destination)
		requireRejectedUDP443(t, err)
		require.Zero(t, probe.calls.Load(), "rejected UDP/443 must not open an outbound connection")
	})
}

func requireNotRejected(t *testing.T, err error, dialErr error) {
	t.Helper()
	require.ErrorIs(t, err, dialErr)
	require.NotErrorIs(t, err, adapter.ErrPacketConnectionRejected)
}

func TestVisionRejectUDP443IsLimitedToUDP443(t *testing.T) {
	dialErr := errors.New("stub dial failure")
	destination443 := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443}
	destination8443 := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 8443}

	t.Run("other_port", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		dialer := &vlessDialer{logger: logger.NOP(), dialer: probe, xrayVisionRejectUDP443: true}
		outbound := &Outbound{logger: logger.NOP(), dialer: probe, xrayVisionRejectUDP443: true}

		_, err := dialer.DialContext(t.Context(), N.NetworkUDP, destination8443)
		requireNotRejected(t, err, dialErr)
		_, err = dialer.ListenPacket(t.Context(), destination8443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.DialContext(t.Context(), N.NetworkUDP, destination8443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.ListenPacket(t.Context(), destination8443)
		requireNotRejected(t, err, dialErr)
		require.EqualValues(t, 4, probe.calls.Load())
	})
	t.Run("flag_disabled", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		dialer := &vlessDialer{logger: logger.NOP(), dialer: probe}
		outbound := &Outbound{logger: logger.NOP(), dialer: probe}

		_, err := dialer.DialContext(t.Context(), N.NetworkUDP, destination443)
		requireNotRejected(t, err, dialErr)
		_, err = dialer.ListenPacket(t.Context(), destination443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.DialContext(t.Context(), N.NetworkUDP, destination443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.ListenPacket(t.Context(), destination443)
		requireNotRejected(t, err, dialErr)
		require.EqualValues(t, 4, probe.calls.Load())
	})
	t.Run("tcp_443", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		dialer := &vlessDialer{logger: logger.NOP(), dialer: probe, xrayVisionRejectUDP443: true}
		outbound := &Outbound{logger: logger.NOP(), dialer: probe, xrayVisionRejectUDP443: true}

		_, err := dialer.DialContext(t.Context(), N.NetworkTCP, destination443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.DialContext(t.Context(), N.NetworkTCP, destination443)
		requireNotRejected(t, err, dialErr)
		require.EqualValues(t, 2, probe.calls.Load())
	})
}

func TestVisionRejectUDP443AppliesToMultiplexPath(t *testing.T) {
	dialErr := errors.New("stub mux dial failure")
	destination443 := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 443}
	destination8443 := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Port: 8443}

	newMultiplexOutbound := func(t *testing.T, probe *rejectProbeDialer, reject bool) *Outbound {
		t.Helper()
		muxClient, err := mux.NewClientWithOptions(probe, logger.NOP(), option.OutboundMultiplexOptions{Enabled: true})
		require.NoError(t, err)
		return &Outbound{
			logger:                 logger.NOP(),
			dialer:                 probe,
			multiplexDialer:        muxClient,
			xrayVisionRejectUDP443: reject,
		}
	}

	t.Run("udp_443_rejected_before_mux_dial", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		outbound := newMultiplexOutbound(t, probe, true)

		_, err := outbound.DialContext(t.Context(), N.NetworkUDP, destination443)
		requireRejectedUDP443(t, err)
		_, err = outbound.ListenPacket(t.Context(), destination443)
		requireRejectedUDP443(t, err)
		require.Zero(t, probe.calls.Load(), "rejected UDP/443 must not open a multiplex stream")
	})
	t.Run("other_destinations_use_mux", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		outbound := newMultiplexOutbound(t, probe, true)

		_, err := outbound.DialContext(t.Context(), N.NetworkTCP, destination443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.DialContext(t.Context(), N.NetworkUDP, destination8443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.ListenPacket(t.Context(), destination8443)
		requireNotRejected(t, err, dialErr)
		require.NotZero(t, probe.calls.Load())
	})
	t.Run("flag_disabled", func(t *testing.T) {
		probe := &rejectProbeDialer{err: dialErr}
		outbound := newMultiplexOutbound(t, probe, false)

		_, err := outbound.DialContext(t.Context(), N.NetworkUDP, destination443)
		requireNotRejected(t, err, dialErr)
		_, err = outbound.ListenPacket(t.Context(), destination443)
		requireNotRejected(t, err, dialErr)
		require.NotZero(t, probe.calls.Load())
	})
}
