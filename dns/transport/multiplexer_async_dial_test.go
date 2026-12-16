package transport

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestMultiplexerExchangeAsyncDoesNotBlockOnDial(t *testing.T) {
	t.Parallel()
	dialStarted := make(chan struct{})
	releaseDial := make(chan struct{})
	var dialOnce sync.Once
	queryWritten := make(chan *mDNS.Msg, 1)
	var writtenId atomic.Uint32
	multiplexer := newQueryMultiplexer(queryMultiplexerOptions{
		dial: func(ctx context.Context) (net.Conn, error) {
			dialOnce.Do(func() { close(dialStarted) })
			select {
			case <-releaseDial:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return newBlockedProbeConn(), nil
		},
		write: func(_ net.Conn, message *mDNS.Msg, queryId uint16) error {
			writtenId.Store(uint32(queryId))
			queryWritten <- message
			return nil
		},
		readNext: func(net.Conn) (*mDNS.Msg, error) {
			query := <-queryWritten
			response := new(mDNS.Msg)
			response.SetReply(query)
			response.Id = uint16(writtenId.Load())
			return response, nil
		},
	})
	defer multiplexer.Close()

	message := new(mDNS.Msg)
	message.SetQuestion("async-dial.example.", mDNS.TypeA)
	var callbackCount atomic.Int32
	callbackErr := make(chan error, 2)
	exchangeReturned := make(chan struct{})
	go func() {
		multiplexer.ExchangeAsync(context.Background(), message, func(response *mDNS.Msg, err error) {
			callbackCount.Add(1)
			callbackErr <- err
		})
		close(exchangeReturned)
	}()

	select {
	case <-dialStarted:
	case <-time.After(time.Second):
		t.Fatal("dial did not start")
	}
	select {
	case <-exchangeReturned:
	case <-time.After(time.Second):
		t.Fatal("ExchangeAsync blocked on connection setup")
	}
	select {
	case err := <-callbackErr:
		t.Fatalf("callback invoked before dial completed: %v", err)
	default:
	}

	close(releaseDial)
	select {
	case err := <-callbackErr:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("callback not invoked after dial completed")
	}
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, int32(1), callbackCount.Load())
}
