package adapter

import (
	"net"
	"net/netip"
	"testing"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestAppendDNSRecordAddresses(t *testing.T) {
	t.Parallel()

	aRecord := &dns.A{
		Hdr: dns.RR_Header{Name: "a.example.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60},
		A:   net.IP{192, 0, 2, 1},
	}
	aaaaRecord := &dns.AAAA{
		Hdr:  dns.RR_Header{Name: "aaaa.example.", Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: 60},
		AAAA: net.ParseIP("2001:db8::1"),
	}
	httpsRecord := &dns.HTTPS{
		SVCB: dns.SVCB{
			Hdr:      dns.RR_Header{Name: "https.example.", Rrtype: dns.TypeHTTPS, Class: dns.ClassINET, Ttl: 60},
			Priority: 1,
			Target:   ".",
			Value: []dns.SVCBKeyValue{
				&dns.SVCBIPv4Hint{Hint: []net.IP{net.ParseIP("::ffff:198.51.100.7")}},
				&dns.SVCBIPv6Hint{Hint: []net.IP{net.ParseIP("2001:db8::2"), net.ParseIP("not-an-ip")}},
			},
		},
	}

	var addresses []netip.Addr
	addresses = AppendDNSRecordAddresses(addresses, aRecord)
	addresses = AppendDNSRecordAddresses(addresses, aaaaRecord)
	addresses = AppendDNSRecordAddresses(addresses, httpsRecord)
	require.Equal(t, []netip.Addr{
		netip.MustParseAddr("192.0.2.1"),
		netip.MustParseAddr("2001:db8::1"),
		netip.MustParseAddr("198.51.100.7"),
		netip.MustParseAddr("2001:db8::2"),
	}, addresses)
	require.True(t, addresses[2].Is4())

	// Reusing the slice must not leak previous elements.
	reused := AppendDNSRecordAddresses(addresses[:0], nil)
	require.Empty(t, reused)
}
