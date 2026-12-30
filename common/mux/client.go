package mux

import (
	"cmp"
	"context"
	"math"
	"net"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing-mux"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type Client = mux.Client

func NewClientWithOptions(dialer N.Dialer, logger logger.Logger, options option.OutboundMultiplexOptions) (*Client, error) {
	if !options.Enabled {
		return nil, nil
	}
	var brutalOptions mux.BrutalOptions
	if options.Brutal != nil && options.Brutal.Enabled {
		if options.Brutal.UpMbps <= 0 || int64(options.Brutal.UpMbps) > math.MaxInt64/C.MbpsToBps {
			return nil, E.New("brutal: invalid upload speed")
		}
		if options.Brutal.DownMbps <= 0 || int64(options.Brutal.DownMbps) > math.MaxInt64/C.MbpsToBps {
			return nil, E.New("brutal: invalid download speed")
		}
		brutalOptions = mux.BrutalOptions{
			Enabled:    true,
			SendBPS:    uint64(options.Brutal.UpMbps) * C.MbpsToBps,
			ReceiveBPS: uint64(options.Brutal.DownMbps) * C.MbpsToBps,
		}
		if brutalOptions.SendBPS < mux.BrutalMinSpeedBPS {
			return nil, E.New("brutal: invalid upload speed")
		}
		if brutalOptions.ReceiveBPS < mux.BrutalMinSpeedBPS {
			return nil, E.New("brutal: invalid download speed")
		}
	}
	// sing-mux only applies min_streams when max_connections is set. Map it
	// onto max_streams in that case so it still controls session reuse.
	// Remove this workaround once sing-mux handles min_streams without
	// max_connections on its own.
	muxMaxStreams := options.MaxStreams
	if options.MaxConnections <= 0 {
		muxMaxStreams = cmp.Or(options.MaxStreams, options.MinStreams, 8)
	}
	return mux.NewClient(mux.Options{
		Dialer:         &clientDialer{dialer},
		Logger:         logger,
		Protocol:       options.Protocol,
		MaxConnections: options.MaxConnections,
		MinStreams:     options.MinStreams,
		MaxStreams:     muxMaxStreams,
		Padding:        options.Padding,
		Brutal:         brutalOptions,
	})
}

type clientDialer struct {
	N.Dialer
}

func (d *clientDialer) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return d.Dialer.DialContext(adapter.OverrideContext(ctx), network, destination)
}

func (d *clientDialer) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return d.Dialer.ListenPacket(adapter.OverrideContext(ctx), destination)
}
