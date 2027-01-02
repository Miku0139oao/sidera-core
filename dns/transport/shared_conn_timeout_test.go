package transport

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

// A query that times out on a silent connection closes it. Others that still
// have time left must move to a new one instead of failing with it.
func TestMultiplexerTimeoutRetriesOtherQueries(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	go func() {
		for first := true; ; first = false {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			silent := first
			go func() {
				defer conn.Close()
				for {
					request, readErr := ReadMessage(conn)
					if readErr != nil {
						return
					}
					if silent {
						continue
					}
					response := new(mDNS.Msg)
					response.SetReply(request)
					_ = WriteMessage(conn, request.Id, response)
				}
			}()
		}
	}()
	multiplexer := newQueryMultiplexer(queryMultiplexerOptions{
		dial: func(context.Context) (net.Conn, error) { return net.Dial("tcp", listener.Addr().String()) },
		write: func(conn net.Conn, message *mDNS.Msg, queryId uint16) error {
			return WriteMessage(conn, queryId, message)
		},
		readNext: func(conn net.Conn) (*mDNS.Msg, error) { return ReadMessage(conn) },
	})
	defer multiplexer.Close()

	short, cancelShort := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelShort()
	shortDone := make(chan error, 1)
	go func() {
		_, exchangeErr := multiplexer.Exchange(short, testDoHMessage())
		shortDone <- exchangeErr
	}()
	time.Sleep(50 * time.Millisecond)
	long, cancelLong := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelLong()
	_, err = multiplexer.Exchange(long, testDoHMessage())
	require.NoError(t, err)
	require.ErrorIs(t, <-shortDone, context.DeadlineExceeded)
}

func TestDoHTimeoutKeepsWorkingConnection(t *testing.T) {
	t.Parallel()
	var silent atomic.Bool
	answer := new(mDNS.Msg)
	answer.SetReply(testDoHMessage())
	raw, err := answer.Pack()
	require.NoError(t, err)
	roundTripper := &testHTTPSRoundTripper{}
	roundTripper.roundTrip = func(request *http.Request) (*http.Response, error) {
		if silent.Load() {
			<-request.Context().Done()
			return nil, request.Context().Err()
		}
		return &http.Response{
			StatusCode: http.StatusOK, ContentLength: int64(len(raw)),
			Body: &countedReadCloser{reader: bytes.NewReader(raw)},
		}, nil
	}
	transport := &HTTPSTransport{
		destination: &url.URL{Scheme: "https", Host: "dns.example"},
		headers:     make(http.Header),
		fallback:    new(atomic.Bool),
		transport:   roundTripper,
	}
	silent.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, exchangeErr := transport.Exchange(ctx, testDoHMessage())
		done <- exchangeErr
	}()
	time.Sleep(50 * time.Millisecond)
	silent.Store(false)
	_, err = transport.Exchange(context.Background(), testDoHMessage())
	require.NoError(t, err)
	require.ErrorIs(t, <-done, context.DeadlineExceeded)
	require.Zero(t, roundTripper.closes.Load(), "closed a connection that answered another query")
}
