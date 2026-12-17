package dns

import (
	"bytes"
	"net/netip"
	"testing"

	mDNS "github.com/miekg/dns"
)

func testTruncateRequest() *mDNS.Msg {
	request := new(mDNS.Msg)
	request.SetQuestion("cache.example.", mDNS.TypeA)
	return request
}

func TestTruncateDNSMessageHeadroom(t *testing.T) {
	request := testTruncateRequest()
	response := testAResponse(request, 300)
	expectedResponse := response.Copy()
	expectedResponse.Compress = true
	expected, err := expectedResponse.Pack()
	if err != nil {
		t.Fatal(err)
	}

	for _, headroom := range [][2]int{{0, 0}, {1024, 1024}, {12, 128}} {
		front, rear := headroom[0], headroom[1]
		buffer, err := TruncateDNSMessage(request, response, front, rear)
		if err != nil {
			t.Fatalf("front=%d rear=%d: %v", front, rear, err)
		}
		if start := buffer.Start(); start != front {
			t.Fatalf("front=%d rear=%d: buffer start = %d, want %d", front, rear, start, front)
		}
		if !bytes.Equal(buffer.Bytes(), expected) {
			t.Fatalf("front=%d rear=%d: packed message differs from response", front, rear)
		}
		trailing := buffer.RawCap() - (buffer.Start() + buffer.Len())
		if trailing < rear {
			t.Fatalf("front=%d rear=%d: trailing headroom = %d, want >= %d", front, rear, trailing, rear)
		}
		buffer.Release()
	}
}

func TestTruncateDNSMessageTruncatesOversize(t *testing.T) {
	request := testTruncateRequest()
	response := testAResponse(request, 300)
	for range 100 {
		response.Answer = append(response.Answer, &mDNS.A{
			Hdr: mDNS.RR_Header{
				Name:   response.Question[0].Name,
				Rrtype: mDNS.TypeA,
				Class:  mDNS.ClassINET,
				Ttl:    300,
			},
			A: netip.MustParseAddr("192.0.2.2").AsSlice(),
		})
	}

	buffer, err := TruncateDNSMessage(request, response, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer buffer.Release()
	if l := buffer.Len(); l > 512 {
		t.Fatalf("truncated message length = %d, want <= 512", l)
	}
	unpacked := new(mDNS.Msg)
	if err := unpacked.Unpack(buffer.Bytes()); err != nil {
		t.Fatalf("truncated message does not unpack: %v", err)
	}
	if !unpacked.Truncated {
		t.Fatal("truncated message does not have the TC bit set")
	}
}

func TestTruncateDNSMessageCompressesWithoutTruncation(t *testing.T) {
	request := testTruncateRequest()
	request.SetEdns0(512, false)
	response := testAResponse(request, 300)
	for range 29 {
		response.Answer = append(response.Answer, &mDNS.A{
			Hdr: mDNS.RR_Header{
				Name:   response.Question[0].Name,
				Rrtype: mDNS.TypeA,
				Class:  mDNS.ClassINET,
				Ttl:    300,
			},
			A: netip.MustParseAddr("192.0.2.2").AsSlice(),
		})
	}
	uncompressedLen := response.Len()
	if uncompressedLen <= 512 {
		t.Fatalf("test response length = %d, want > 512", uncompressedLen)
	}

	buffer, err := TruncateDNSMessage(request, response, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer buffer.Release()
	if l := buffer.Len(); l > 512 {
		t.Fatalf("compressed message length = %d, want <= 512", l)
	}
	if l := buffer.Len(); l >= uncompressedLen {
		t.Fatalf("compressed message length = %d, want < %d", l, uncompressedLen)
	}
	unpacked := new(mDNS.Msg)
	if err := unpacked.Unpack(buffer.Bytes()); err != nil {
		t.Fatalf("compressed message does not unpack: %v", err)
	}
	if unpacked.Truncated {
		t.Fatal("compressed message has the TC bit set")
	}
	if len(unpacked.Answer) != len(response.Answer) {
		t.Fatalf("compressed message answers = %d, want %d", len(unpacked.Answer), len(response.Answer))
	}
	if response.Compress {
		t.Fatal("TruncateDNSMessage mutated the source response")
	}
	if response.Len() != uncompressedLen {
		t.Fatalf("source response length changed to %d, want %d", response.Len(), uncompressedLen)
	}
}
