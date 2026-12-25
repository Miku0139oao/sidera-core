package tsubasa

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

func TestNewOutboundValidation(t *testing.T) {
	valid := option.TsubasaOutboundOptions{
		ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: 15300},
		Password:      "secret",
	}
	for name, change := range map[string]func(*option.TsubasaOutboundOptions){
		"missing password":        func(options *option.TsubasaOutboundOptions) { options.Password = "" },
		"paths too small":         func(options *option.TsubasaOutboundOptions) { options.Paths = -1 },
		"paths too large":         func(options *option.TsubasaOutboundOptions) { options.Paths = 17 },
		"mtu too small":           func(options *option.TsubasaOutboundOptions) { options.MTU = 1199 },
		"mtu too large":           func(options *option.TsubasaOutboundOptions) { options.MTU = 65508 },
		"unknown obfs prefix":     func(options *option.TsubasaOutboundOptions) { options.ObfsPrefix = "quic" },
		"tls prefix without obfs": func(options *option.TsubasaOutboundOptions) { options.ObfsPrefix = "tls" },
	} {
		t.Run(name, func(t *testing.T) {
			options := valid
			change(&options)
			_, err := NewOutbound(t.Context(), nil, logger.NOP(), "tsubasa", options)
			require.Error(t, err)
		})
	}
}

func TestNewOutboundDefaults(t *testing.T) {
	outbound, err := NewOutbound(t.Context(), nil, logger.NOP(), "tsubasa", option.TsubasaOutboundOptions{
		ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: 15300},
		Password:      "secret",
		Obfs:          true,
		ObfsPrefix:    "tls",
	})
	require.NoError(t, err)
	tsubasaOutbound, loaded := outbound.(*Outbound)
	require.True(t, loaded)
	require.Equal(t, 1, tsubasaOutbound.config.Paths)
	require.Equal(t, 1452, tsubasaOutbound.config.MTU)
	require.Equal(t, "tls", tsubasaOutbound.config.ObfsPrefix)
	require.Equal(t, []string{"tcp", "udp"}, outbound.Network())
	require.Equal(t, "tsubasa", outbound.Type())
	require.NoError(t, tsubasaOutbound.Close())
	_, err = tsubasaOutbound.DialContext(context.Background(), "tcp", M.ParseSocksaddr("example.com:80"))
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestOutboundHandshakeCancellation(t *testing.T) {
	// A listening socket that never answers: the UDP dial succeeds at once and
	// the handshake has to wait for a response that does not come.
	blackhole, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer blackhole.Close()
	addrPort := blackhole.LocalAddr().(*net.UDPAddr).AddrPort()
	tsubasaOutbound, err := NewOutbound(t.Context(), nil, logger.NOP(), "tsubasa", option.TsubasaOutboundOptions{
		ServerOptions: option.ServerOptions{Server: netip.AddrFrom4([4]byte{127, 0, 0, 1}).String(), ServerPort: addrPort.Port()},
		Password:      "secret",
	})
	require.NoError(t, err)
	outbound := tsubasaOutbound.(*Outbound)

	// A request giving up does not stop the shared handshake.
	requestCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = outbound.DialContext(requestCtx, "tcp", M.ParseSocksaddr("example.com:80"))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Closing the outbound cancels the handshake instead of waiting for its
	// timeout.
	closed := make(chan error, 1)
	go func() { closed <- outbound.Close() }()
	select {
	case err = <-closed:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not cancel the pending handshake")
	}
	_, err = outbound.DialContext(context.Background(), "tcp", M.ParseSocksaddr("example.com:80"))
	require.ErrorIs(t, err, net.ErrClosed)
}
