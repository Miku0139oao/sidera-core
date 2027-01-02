package transport

import (
	"context"
	"sync"

	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"

	mDNS "github.com/miekg/dns"
)

type AsyncExchanger = func(ctx context.Context, callback func(response *mDNS.Msg, err error))

// ExchangeSequential tries exchangers in order until accept returns true
// (nil accept means err == nil); the last result is delivered as-is.
func ExchangeSequential(ctx context.Context, exchangers []AsyncExchanger, accept func(response *mDNS.Msg, err error) bool, callback func(response *mDNS.Msg, err error)) {
	if len(exchangers) == 0 {
		callback(nil, E.New("missing exchangers"))
		return
	}
	if accept == nil {
		accept = func(response *mDNS.Msg, err error) bool {
			return err == nil
		}
	}
	sequential := &sequentialExchange{
		ctx:        ctx,
		exchangers: exchangers,
		accept:     accept,
		callback:   callback,
	}
	sequential.run(0)
}

type sequentialExchange struct {
	ctx        context.Context
	exchangers []AsyncExchanger
	accept     func(response *mDNS.Msg, err error) bool
	callback   func(response *mDNS.Msg, err error)
}

func (s *sequentialExchange) run(index int) {
	for index < len(s.exchangers) {
		ctxErr := s.ctx.Err()
		if ctxErr != nil {
			s.callback(nil, ctxErr)
			return
		}
		currentIndex := index
		state := &sequentialCallState{}
		s.exchangers[currentIndex](s.ctx, func(response *mDNS.Msg, err error) {
			if currentIndex == len(s.exchangers)-1 || s.accept(response, err) {
				s.callback(response, err)
				return
			}
			state.access.Lock()
			if state.returned {
				state.access.Unlock()
				s.run(currentIndex + 1)
				return
			}
			state.continued = true
			state.access.Unlock()
		})
		state.access.Lock()
		state.returned = true
		continued := state.continued
		state.access.Unlock()
		if !continued {
			return
		}
		index = currentIndex + 1
	}
}

type sequentialCallState struct {
	access    sync.Mutex
	returned  bool
	continued bool
}

// ExchangeNames queries one host under several candidate names, in order of
// preference, either one after another or all at once. The first name that
// exists is delivered. If none does, the answer for the most preferred name is,
// or all errors if there is no answer at all.
func ExchangeNames(ctx context.Context, exchangers []AsyncExchanger, parallel bool, callback func(response *mDNS.Msg, err error)) {
	if len(exchangers) == 0 {
		callback(nil, E.New("missing exchangers"))
		return
	}
	if len(exchangers) == 1 {
		exchangers[0](ctx, callback)
		return
	}
	exchangeCtx, cancel := context.WithCancel(ctx)
	state := &nameExchange{
		cancel:   cancel,
		results:  make([]nameResult, len(exchangers)),
		callback: callback,
	}
	if parallel {
		for index, exchanger := range exchangers {
			exchanger(exchangeCtx, func(response *mDNS.Msg, err error) {
				state.complete(index, response, err)
			})
		}
		return
	}
	orderedExchangers := make([]AsyncExchanger, 0, len(exchangers))
	for index, exchanger := range exchangers {
		orderedExchangers = append(orderedExchangers, func(ctx context.Context, callback func(response *mDNS.Msg, err error)) {
			exchanger(ctx, func(response *mDNS.Msg, err error) {
				state.complete(index, response, err)
				callback(response, err)
			})
		})
	}
	ExchangeSequential(exchangeCtx, orderedExchangers, nameExists, func(_ *mDNS.Msg, err error) {
		// Not every name was queried if the context ended in between.
		state.abort(err)
	})
}

func nameExists(response *mDNS.Msg, err error) bool {
	return err == nil && response != nil && response.Rcode == mDNS.RcodeSuccess
}

type nameResult struct {
	completed bool
	response  *mDNS.Msg
	err       error
}

type nameExchange struct {
	access   sync.Mutex
	done     bool
	results  []nameResult
	cancel   context.CancelFunc
	callback func(response *mDNS.Msg, err error)
}

func (s *nameExchange) complete(index int, response *mDNS.Msg, err error) {
	s.access.Lock()
	if s.done {
		s.access.Unlock()
		return
	}
	s.results[index] = nameResult{completed: true, response: response, err: err}
	for _, result := range s.results {
		if !result.completed {
			s.access.Unlock()
			return
		}
		if nameExists(result.response, result.err) {
			s.finishLocked(result.response, nil)
			return
		}
	}
	s.finishLocked(s.fallbackLocked(nil))
}

func (s *nameExchange) abort(err error) {
	s.access.Lock()
	if s.done {
		s.access.Unlock()
		return
	}
	s.finishLocked(s.fallbackLocked(err))
}

func (s *nameExchange) fallbackLocked(err error) (*mDNS.Msg, error) {
	var nameErrors []error
	for _, result := range s.results {
		if result.completed && result.err == nil {
			return result.response, nil
		}
		if result.err != nil {
			nameErrors = append(nameErrors, result.err)
		}
	}
	if len(nameErrors) == 0 {
		return nil, err
	}
	return nil, E.Errors(nameErrors...)
}

// finishLocked releases the lock.
func (s *nameExchange) finishLocked(response *mDNS.Msg, err error) {
	s.done = true
	s.access.Unlock()
	s.cancel()
	s.callback(response, err)
}

func NewFanOutRequest(message *mDNS.Msg, fqdn string, authenticatedData bool) *mDNS.Msg {
	question := message.Question[0]
	question.Name = fqdn
	request := &mDNS.Msg{
		MsgHdr: mDNS.MsgHdr{
			Id:                message.Id,
			RecursionDesired:  true,
			AuthenticatedData: authenticatedData,
		},
		Question: []mDNS.Question{question},
		Compress: true,
	}
	request.SetEdns0(buf.UDPBufferSize, false)
	return request
}
