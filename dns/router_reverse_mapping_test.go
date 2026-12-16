package dns

import (
	"context"
	"encoding/binary"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/contrab/freelru"
	"github.com/sagernet/sing/contrab/maphash"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func newReverseMappingTestRouter() *Router {
	return &Router{
		dnsReverseMapping: common.Must1(freelru.New[netip.Addr, string](1024, maphash.NewHasher[netip.Addr]().Hash32, true)),
		dnsECHPublicNames: common.Must1(freelru.New[string, string](1024, maphash.NewHasher[string]().Hash32, true)),
	}
}

func testECHConfigList(publicName string) []byte {
	contents := []byte{0x01}                                   // config_id
	contents = binary.BigEndian.AppendUint16(contents, 0x0020) // kem_id: X25519
	contents = append(contents, 0x00, 0x01, 0xaa)              // public_key
	contents = append(contents, 0x00, 0x02, 0x13, 0x01)        // cipher_suites
	contents = append(contents, 0x00)                          // maximum_name_length
	contents = append(contents, byte(len(publicName)))
	contents = append(contents, publicName...)
	config := binary.BigEndian.AppendUint16(nil, 0xfe0d)
	config = binary.BigEndian.AppendUint16(config, uint16(len(contents)))
	config = append(config, contents...)
	list := binary.BigEndian.AppendUint16(nil, uint16(len(config)))
	return append(list, config...)
}

func lookupMappedDomain(t *testing.T, router *Router, ip string) string {
	t.Helper()
	domain, loaded := router.LookupReverseMapping(netip.MustParseAddr(ip))
	require.True(t, loaded)
	return domain
}

func successResponse(answers ...mDNS.RR) *mDNS.Msg {
	return &mDNS.Msg{
		MsgHdr: mDNS.MsgHdr{Rcode: mDNS.RcodeSuccess},
		Answer: answers,
	}
}

func TestRecordReverseMappingQuestionDomainAndLifetime(t *testing.T) {
	t.Parallel()
	router := newReverseMappingTestRouter()
	message := &mDNS.Msg{Question: []mDNS.Question{{Name: "www.example.com.", Qtype: mDNS.TypeA, Qclass: mDNS.ClassINET}}}
	answer := &mDNS.A{
		Hdr: mDNS.RR_Header{Name: "target.cdn.example.net.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 600},
		A:   net.IP{192, 0, 2, 1},
	}
	router.recordReverseMapping(message, successResponse(answer), nil)
	require.Equal(t, "www.example.com", lookupMappedDomain(t, router, "192.0.2.1"))
	_, firstExpireAt, loaded := router.dnsReverseMapping.GetWithLifetime(netip.MustParseAddr("192.0.2.1"))
	require.True(t, loaded)
	require.WithinDuration(t, time.Now().Add(600*time.Second), firstExpireAt, 5*time.Second)

	// A shorter lifetime for the same domain must not shrink the live entry.
	shortAnswer := &mDNS.A{
		Hdr: mDNS.RR_Header{Name: "target.cdn.example.net.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 0},
		A:   net.IP{192, 0, 2, 1},
	}
	router.recordReverseMapping(message, successResponse(shortAnswer), nil)
	_, keptExpireAt, loaded := router.dnsReverseMapping.GetWithLifetime(netip.MustParseAddr("192.0.2.1"))
	require.True(t, loaded)
	require.True(t, keptExpireAt.Equal(firstExpireAt))

	// A zero TTL is clamped to a one second lifetime.
	zeroTTLMessage := &mDNS.Msg{Question: []mDNS.Question{{Name: "zero.example.com.", Qtype: mDNS.TypeA, Qclass: mDNS.ClassINET}}}
	zeroTTLAnswer := &mDNS.A{
		Hdr: mDNS.RR_Header{Name: "zero.example.com.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 0},
		A:   net.IP{192, 0, 2, 9},
	}
	router.recordReverseMapping(zeroTTLMessage, successResponse(zeroTTLAnswer), nil)
	require.Equal(t, "zero.example.com", lookupMappedDomain(t, router, "192.0.2.9"))
	_, zeroExpireAt, loaded := router.dnsReverseMapping.GetWithLifetime(netip.MustParseAddr("192.0.2.9"))
	require.True(t, loaded)
	remaining := time.Until(zeroExpireAt)
	require.Positive(t, remaining)
	require.LessOrEqual(t, remaining, time.Second)

	// A different domain replaces the existing mapping.
	otherMessage := &mDNS.Msg{Question: []mDNS.Question{{Name: "other.example.com.", Qtype: mDNS.TypeA, Qclass: mDNS.ClassINET}}}
	otherAnswer := &mDNS.A{
		Hdr: mDNS.RR_Header{Name: "other.example.com.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 60},
		A:   net.IP{192, 0, 2, 1},
	}
	router.recordReverseMapping(otherMessage, successResponse(otherAnswer), nil)
	require.Equal(t, "other.example.com", lookupMappedDomain(t, router, "192.0.2.1"))
}

func TestRecordReverseMappingHTTPSHintsAndECHPublicName(t *testing.T) {
	t.Parallel()
	router := newReverseMappingTestRouter()
	message := &mDNS.Msg{Question: []mDNS.Question{{Name: "_443._https.example.com.", Qtype: mDNS.TypeHTTPS, Qclass: mDNS.ClassINET}}}
	record := &mDNS.HTTPS{
		SVCB: mDNS.SVCB{
			Hdr:      mDNS.RR_Header{Name: "_443._https.example.com.", Rrtype: mDNS.TypeHTTPS, Class: mDNS.ClassINET, Ttl: 60},
			Priority: 1,
			Target:   ".",
			Value: []mDNS.SVCBKeyValue{
				&mDNS.SVCBIPv4Hint{Hint: []net.IP{net.ParseIP("192.0.2.2")}},
				&mDNS.SVCBIPv6Hint{Hint: []net.IP{net.ParseIP("2001:db8::2")}},
				&mDNS.SVCBECHConfig{ECH: testECHConfigList("public.example")},
			},
		},
	}
	router.recordReverseMapping(message, successResponse(record), nil)
	require.Equal(t, "public.example", router.LookupECHPublicName("example.com"))
	require.Equal(t, "example.com", lookupMappedDomain(t, router, "192.0.2.2"))
	require.Equal(t, "example.com", lookupMappedDomain(t, router, "2001:db8::2"))
	_, expireAt, loaded := router.dnsECHPublicNames.GetWithLifetime("example.com")
	require.True(t, loaded)
	require.Greater(t, time.Until(expireAt), (C.DefaultDNSTTL-10)*time.Second)

	// A follow-up HTTPS answer without an ECH public name clears the cached entry.
	followUp := successResponse(&mDNS.A{
		Hdr: mDNS.RR_Header{Name: "example.com.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 60},
		A:   net.IP{192, 0, 2, 3},
	})
	followUpQuestion := &mDNS.Msg{Question: []mDNS.Question{{Name: "example.com.", Qtype: mDNS.TypeHTTPS, Qclass: mDNS.ClassINET}}}
	router.recordReverseMapping(followUpQuestion, followUp, nil)
	require.Empty(t, router.LookupECHPublicName("example.com"))
	require.Equal(t, "example.com", lookupMappedDomain(t, router, "192.0.2.3"))
}

func TestRecordReverseMappingEarlyReturns(t *testing.T) {
	t.Parallel()
	require.Empty(t, (&Router{}).LookupECHPublicName("example.com"))

	// Without a reverse mapping cache the ECH public name is still recorded.
	echOnlyRouter := &Router{
		dnsECHPublicNames: common.Must1(freelru.New[string, string](16, maphash.NewHasher[string]().Hash32, true)),
	}
	message := &mDNS.Msg{Question: []mDNS.Question{{Name: "example.com.", Qtype: mDNS.TypeHTTPS, Qclass: mDNS.ClassINET}}}
	record := &mDNS.HTTPS{
		SVCB: mDNS.SVCB{
			Hdr:      mDNS.RR_Header{Name: "example.com.", Rrtype: mDNS.TypeHTTPS, Class: mDNS.ClassINET, Ttl: 60},
			Priority: 1,
			Target:   ".",
			Value: []mDNS.SVCBKeyValue{
				&mDNS.SVCBIPv4Hint{Hint: []net.IP{net.ParseIP("192.0.2.2")}},
				&mDNS.SVCBECHConfig{ECH: testECHConfigList("public.example")},
			},
		},
	}
	echOnlyRouter.recordReverseMapping(message, successResponse(record), nil)
	require.Equal(t, "public.example", echOnlyRouter.LookupECHPublicName("example.com"))
	_, loaded := echOnlyRouter.LookupReverseMapping(netip.MustParseAddr("192.0.2.2"))
	require.False(t, loaded)

	// Non-success responses are ignored and do not clear cached entries.
	failureRouter := newReverseMappingTestRouter()
	failureRouter.recordReverseMapping(message, successResponse(record), nil)
	require.Equal(t, "public.example", failureRouter.LookupECHPublicName("example.com"))
	failureRouter.recordReverseMapping(message, &mDNS.Msg{
		MsgHdr: mDNS.MsgHdr{Rcode: mDNS.RcodeNameError},
		Answer: []mDNS.RR{&mDNS.A{Hdr: mDNS.RR_Header{Name: "example.com.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 60}, A: net.IP{192, 0, 2, 4}}},
	}, nil)
	require.Equal(t, "public.example", failureRouter.LookupECHPublicName("example.com"))
	_, loaded = failureRouter.LookupReverseMapping(netip.MustParseAddr("192.0.2.4"))
	require.False(t, loaded)

	// FakeIP transport answers are skipped.
	fakeIPRouter := newReverseMappingTestRouter()
	fakeIPRouter.recordReverseMapping(message, successResponse(record), fakeIPTestTransport{})
	require.Empty(t, fakeIPRouter.LookupECHPublicName("example.com"))
	_, loaded = fakeIPRouter.LookupReverseMapping(netip.MustParseAddr("192.0.2.2"))
	require.False(t, loaded)
}

type fakeIPTestTransport struct{}

func (fakeIPTestTransport) Start(adapter.StartStage) error { return nil }
func (fakeIPTestTransport) Close() error                   { return nil }
func (fakeIPTestTransport) Type() string                   { return C.DNSTypeFakeIP }
func (fakeIPTestTransport) Tag() string                    { return "fakeip" }
func (fakeIPTestTransport) Dependencies() []string         { return nil }
func (fakeIPTestTransport) Reset()                         {}
func (fakeIPTestTransport) Exchange(context.Context, *mDNS.Msg) (*mDNS.Msg, error) {
	return nil, nil
}
func (fakeIPTestTransport) ExchangeAsync(context.Context, *mDNS.Msg, func(*mDNS.Msg, error)) {}

func TestFinishExchangeAsyncDisableReverseMapping(t *testing.T) {
	t.Parallel()
	message := &mDNS.Msg{Question: []mDNS.Question{{Name: "www.example.com.", Qtype: mDNS.TypeA, Qclass: mDNS.ClassINET}}}
	response := successResponse(&mDNS.A{
		Hdr: mDNS.RR_Header{Name: "www.example.com.", Rrtype: mDNS.TypeA, Class: mDNS.ClassINET, Ttl: 60},
		A:   net.IP{192, 0, 2, 1},
	})
	callback := func(*mDNS.Msg, error) {}

	disabledRouter := newReverseMappingTestRouter()
	disabledRouter.finishExchangeAsync(message, adapter.DNSQueryOptions{DisableReverseMapping: true}, nil, response, nil, callback)
	_, loaded := disabledRouter.LookupReverseMapping(netip.MustParseAddr("192.0.2.1"))
	require.False(t, loaded)

	enabledRouter := newReverseMappingTestRouter()
	enabledRouter.finishExchangeAsync(message, adapter.DNSQueryOptions{}, nil, response, nil, callback)
	require.Equal(t, "www.example.com", lookupMappedDomain(t, enabledRouter, "192.0.2.1"))
}
