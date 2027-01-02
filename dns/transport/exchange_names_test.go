package transport

import (
	"context"
	"errors"
	"testing"
	"time"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func nameAnswer(name string, rcode int, err error, delay time.Duration) AsyncExchanger {
	return func(ctx context.Context, callback func(response *mDNS.Msg, err error)) {
		go func() {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				callback(nil, ctx.Err())
				return
			}
			if err != nil {
				callback(nil, err)
				return
			}
			message := new(mDNS.Msg)
			message.SetQuestion(name, mDNS.TypeA)
			message.Rcode = rcode
			callback(message, nil)
		}()
	}
}

func TestExchangeNames(t *testing.T) {
	t.Parallel()
	failure := errors.New("failure")
	for _, test := range []struct {
		name       string
		exchangers []AsyncExchanger
		expected   string
		err        bool
	}{
		{"fast search domain failure", []AsyncExchanger{
			nameAnswer("host.example.", mDNS.RcodeSuccess, nil, 50*time.Millisecond),
			nameAnswer("host.example.lan.", mDNS.RcodeNameError, nil, 0),
		}, "host.example.", false},
		{"preferred name wins", []AsyncExchanger{
			nameAnswer("host.example.", mDNS.RcodeSuccess, nil, 50*time.Millisecond),
			nameAnswer("host.example.lan.", mDNS.RcodeSuccess, nil, 0),
		}, "host.example.", false},
		{"search domain is used", []AsyncExchanger{
			nameAnswer("host.", mDNS.RcodeNameError, nil, 0),
			nameAnswer("host.lan.", mDNS.RcodeSuccess, nil, 10*time.Millisecond),
		}, "host.lan.", false},
		{"no name exists", []AsyncExchanger{
			nameAnswer("host.example.", mDNS.RcodeNameError, nil, 10*time.Millisecond),
			nameAnswer("host.example.lan.", mDNS.RcodeNameError, nil, 0),
		}, "host.example.", false},
		{"answer is better than error", []AsyncExchanger{
			nameAnswer("", 0, failure, 0),
			nameAnswer("host.lan.", mDNS.RcodeNameError, nil, 0),
		}, "host.lan.", false},
		{"only errors", []AsyncExchanger{nameAnswer("", 0, failure, 0), nameAnswer("", 0, failure, 0)}, "", true},
	} {
		for _, parallel := range []bool{false, true} {
			t.Run(test.name, func(t *testing.T) {
				type result struct {
					response *mDNS.Msg
					err      error
				}
				results := make(chan result, 2)
				ExchangeNames(context.Background(), test.exchangers, parallel, func(response *mDNS.Msg, err error) {
					results <- result{response, err}
				})
				answer := <-results
				if test.err {
					require.ErrorIs(t, answer.err, failure)
				} else {
					require.NoError(t, answer.err)
					require.Equal(t, test.expected, answer.response.Question[0].Name)
				}
				time.Sleep(10 * time.Millisecond)
				require.Empty(t, results, "called back more than once")
			})
		}
	}
}

func TestExchangeNamesCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 2)
	ExchangeNames(ctx, []AsyncExchanger{nameAnswer("a.", 0, nil, time.Hour), nameAnswer("b.", 0, nil, time.Hour)}, false, func(_ *mDNS.Msg, err error) {
		done <- err
	})
	require.ErrorIs(t, <-done, context.Canceled)
}
