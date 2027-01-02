package v2raygrpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/tls"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

var _ adapter.V2RayClientTransport = (*Client)(nil)

var errAttemptSuperseded = errors.New("connection attempt superseded by a reset")

type clientDialAttempt struct {
	cancel context.CancelFunc
	done   chan struct{}
	conn   *grpc.ClientConn
	err    error
}

type Client struct {
	ctx         context.Context
	cancel      context.CancelCauseFunc
	serverAddr  string
	serviceName string
	dialOptions []grpc.DialOption
	stateAccess sync.Mutex
	conn        *grpc.ClientConn
	attempt     *clientDialAttempt
	closed      bool
	closeOnce   sync.Once
	closeErr    error
}

func NewClient(ctx context.Context, dialer N.Dialer, serverAddr M.Socksaddr, options option.V2RayGRPCOptions, tlsConfig tls.Config) (adapter.V2RayClientTransport, error) {
	var dialOptions []grpc.DialOption
	if tlsConfig != nil {
		if !common.Contains(tlsConfig.NextProtos(), http2.NextProtoTLS) {
			tlsConfig.SetNextProtos(append([]string{http2.NextProtoTLS}, tlsConfig.NextProtos()...))
		}
		dialer = tls.NewDialer(dialer, tlsConfig)
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(NewTLSTransportCredentials(tlsConfig)))
	} else {
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	if options.IdleTimeout > 0 {
		dialOptions = append(dialOptions, grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                time.Duration(options.IdleTimeout),
			Timeout:             time.Duration(options.PingTimeout),
			PermitWithoutStream: options.PermitWithoutStream,
		}))
	}
	dialOptions = append(dialOptions, grpc.WithConnectParams(grpc.ConnectParams{
		Backoff: backoff.Config{
			BaseDelay:  500 * time.Millisecond,
			Multiplier: 1.5,
			Jitter:     0.2,
			MaxDelay:   19 * time.Second,
		},
		MinConnectTimeout: 5 * time.Second,
	}))
	dialOptions = append(dialOptions, grpc.WithContextDialer(func(ctx context.Context, server string) (net.Conn, error) {
		return dialer.DialContext(ctx, N.NetworkTCP, M.ParseSocksaddr(server))
	}))
	//nolint:staticcheck
	dialOptions = append(dialOptions, grpc.WithReturnConnectionError())
	clientContext, cancel := context.WithCancelCause(ctx)
	return &Client{
		ctx:         clientContext,
		cancel:      cancel,
		serverAddr:  serverAddr.String(),
		serviceName: options.ServiceName,
		dialOptions: dialOptions,
	}, nil
}

func (c *Client) startConnectLocked() *clientDialAttempt {
	ctx, cancel := context.WithCancel(c.ctx)
	attempt := &clientDialAttempt{cancel: cancel, done: make(chan struct{})}
	c.attempt = attempt
	go func() {
		defer cancel()
		//nolint:staticcheck
		conn, err := grpc.DialContext(ctx, c.serverAddr, c.dialOptions...)
		c.stateAccess.Lock()
		if c.closed {
			if err == nil {
				attempt.err = net.ErrClosed
			} else {
				attempt.err = err
			}
		} else if c.attempt != attempt {
			attempt.err = errAttemptSuperseded
		} else {
			attempt.conn = conn
			attempt.err = err
			c.attempt = nil
			if err == nil {
				c.conn = conn
			}
		}
		closeLate := conn != nil && (err != nil || c.closed || attempt.conn != conn)
		c.stateAccess.Unlock()
		if closeLate {
			_ = conn.Close()
		}
		close(attempt.done)
	}()
	return attempt
}

func (c *Client) connect(ctx context.Context) (*grpc.ClientConn, error) {
	for {
		c.stateAccess.Lock()
		if c.closed {
			c.stateAccess.Unlock()
			return nil, net.ErrClosed
		}
		if cause := context.Cause(c.ctx); cause != nil {
			c.stateAccess.Unlock()
			return nil, cause
		}
		if c.conn != nil && c.conn.GetState() != connectivity.Shutdown {
			conn := c.conn
			c.stateAccess.Unlock()
			return conn, nil
		}
		c.conn = nil
		attempt := c.attempt
		if attempt == nil {
			attempt = c.startConnectLocked()
		}
		c.stateAccess.Unlock()

		select {
		case <-attempt.done:
			if errors.Is(attempt.err, errAttemptSuperseded) {
				continue
			}
			if attempt.err != nil {
				return nil, attempt.err
			}
			c.stateAccess.Lock()
			valid := !c.closed && c.conn == attempt.conn && attempt.conn != nil && attempt.conn.GetState() != connectivity.Shutdown
			c.stateAccess.Unlock()
			if valid {
				return attempt.conn, nil
			}
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-c.ctx.Done():
			cause := context.Cause(c.ctx)
			if cause == nil {
				cause = net.ErrClosed
			}
			return nil, cause
		}
	}
}

func (c *Client) DialContext(ctx context.Context) (net.Conn, error) {
	clientConn, err := c.connect(ctx)
	if err != nil {
		return nil, err
	}
	client := NewGunServiceClient(clientConn).(GunServiceCustomNameClient)
	// The stream must outlive the dial context: callers such as parallel dialing
	// cancel it once a winner is chosen. Only propagate cancellation until the
	// stream has been created.
	streamContext, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	stopPropagation := context.AfterFunc(ctx, func() {
		cancel(context.Cause(ctx))
	})
	stream, err := client.TunCustomName(streamContext, c.serviceName)
	if err != nil {
		stopPropagation()
		cancel(err)
		return nil, err
	}
	if !stopPropagation() {
		return nil, context.Cause(ctx)
	}
	return NewGRPCConn(stream, cancel), nil
}

// Reset drops the current connection, such as after a network change. Unlike
// Close, later dials establish a new one.
func (c *Client) Reset() {
	c.stateAccess.Lock()
	conn := c.conn
	attempt := c.attempt
	c.conn = nil
	c.attempt = nil
	c.stateAccess.Unlock()
	if attempt != nil {
		attempt.cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.stateAccess.Lock()
		c.closed = true
		conn := c.conn
		c.conn = nil
		c.stateAccess.Unlock()
		c.cancel(net.ErrClosed)
		if conn != nil {
			c.closeErr = conn.Close()
		}
	})
	return c.closeErr
}
