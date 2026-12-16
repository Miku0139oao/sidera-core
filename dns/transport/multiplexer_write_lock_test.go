package transport

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mDNS "github.com/miekg/dns"
)

func TestMultiplexerSerializesConcurrentWrites(t *testing.T) {
	t.Parallel()
	const queryCount = 4

	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
	)
	type writtenQuery struct {
		queryID uint16
		message *mDNS.Msg
	}
	written := make(chan writtenQuery, queryCount)
	done := make(chan struct{})

	multiplexer := newQueryMultiplexer(queryMultiplexerOptions{
		dial: func(context.Context) (net.Conn, error) {
			return newBlockedProbeConn(), nil
		},
		write: func(_ net.Conn, message *mDNS.Msg, queryId uint16) error {
			current := inFlight.Add(1)
			for {
				maximum := maxInFlight.Load()
				if current <= maximum || maxInFlight.CompareAndSwap(maximum, current) {
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
			written <- writtenQuery{queryID: queryId, message: message}
			inFlight.Add(-1)
			return nil
		},
		readNext: func(net.Conn) (*mDNS.Msg, error) {
			select {
			case query := <-written:
				response := new(mDNS.Msg)
				response.SetReply(query.message)
				response.Id = query.queryID
				return response, nil
			case <-done:
				return nil, net.ErrClosed
			}
		},
	})
	defer multiplexer.Close()

	var (
		start     sync.WaitGroup
		callbacks sync.WaitGroup
		failures  atomic.Int32
		cancels   []context.CancelFunc
	)
	start.Add(1)
	for index := 0; index < queryCount; index++ {
		message := new(mDNS.Msg)
		message.SetQuestion("write-lock-"+string(rune('a'+index))+".example.", mDNS.TypeA)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		cancels = append(cancels, cancel)
		callbacks.Add(1)
		go func() {
			defer callbacks.Done()
			start.Wait()
			multiplexer.ExchangeAsync(ctx, message, func(response *mDNS.Msg, err error) {
				if err != nil || response == nil {
					failures.Add(1)
				}
			})
		}()
	}
	start.Done()
	callbacks.Wait()
	for _, cancel := range cancels {
		cancel()
	}
	close(done)

	if failures.Load() != 0 {
		t.Fatalf("ExchangeAsync callbacks failed: %d", failures.Load())
	}
	if maximum := maxInFlight.Load(); maximum != 1 {
		t.Fatalf("concurrent conn writes detected: max in-flight = %d", maximum)
	}
}
