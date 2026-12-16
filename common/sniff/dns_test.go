package sniff_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/sniff"
	C "github.com/Miku0139oao/sidera-core/constant"

	mDNS "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestSniffDNS(t *testing.T) {
	t.Parallel()
	query, err := hex.DecodeString("740701000001000000000000012a06676f6f676c6503636f6d0000010001")
	require.NoError(t, err)
	var metadata adapter.InboundContext
	err = sniff.DomainNameQuery(context.TODO(), &metadata, query)
	require.NoError(t, err)
	require.Equal(t, C.ProtocolDNS, metadata.Protocol)
}

func TestSniffStreamDNS(t *testing.T) {
	t.Parallel()
	query, err := hex.DecodeString("001e740701000001000000000000012a06676f6f676c6503636f6d0000010001")
	require.NoError(t, err)
	var metadata adapter.InboundContext
	err = sniff.StreamDomainNameQuery(context.TODO(), &metadata, bytes.NewReader(query))
	require.NoError(t, err)
	require.Equal(t, C.ProtocolDNS, metadata.Protocol)
}

func TestSniffIncompleteStreamDNS(t *testing.T) {
	t.Parallel()
	query, err := hex.DecodeString("001e740701000001000000000000")
	require.NoError(t, err)
	var metadata adapter.InboundContext
	err = sniff.StreamDomainNameQuery(context.TODO(), &metadata, bytes.NewReader(query))
	require.ErrorIs(t, err, sniff.ErrNeedMoreData)
}

func TestSniffNotStreamDNS(t *testing.T) {
	t.Parallel()
	query, err := hex.DecodeString("001e740701000000000000000000")
	require.NoError(t, err)
	var metadata adapter.InboundContext
	err = sniff.StreamDomainNameQuery(context.TODO(), &metadata, bytes.NewReader(query))
	require.NotEmpty(t, err)
	require.NotErrorIs(t, err, sniff.ErrNeedMoreData)
}

func TestSniffDNSClassifiers(t *testing.T) {
	t.Parallel()
	validQuery := "740701000001000000000000012a06676f6f676c6503636f6d0000010001"
	invalidPackets := map[string]string{
		"opcode":              "740709000001000000000000012a06676f6f676c6503636f6d0000010001",
		"authoritative":       "740705000001000000000000012a06676f6f676c6503636f6d0000010001",
		"truncated":           "740703000001000000000000012a06676f6f676c6503636f6d0000010001",
		"recursion available": "740701800001000000000000012a06676f6f676c6503636f6d0000010001",
		"error rcode":         "740701010001000000000000012a06676f6f676c6503636f6d0000010001",
		"no questions":        "740701000000000000000000012a06676f6f676c6503636f6d0000010001",
		"answer count":        "740701000001000100000000012a06676f6f676c6503636f6d0000010001",
		"authority count":     "740701000001000000010000012a06676f6f676c6503636f6d0000010001",
		"trailing garbage":    validQuery + "00",
	}
	for name, packetHex := range invalidPackets {
		packet, err := hex.DecodeString(packetHex)
		require.NoError(t, err)
		var metadata adapter.InboundContext
		err = sniff.DomainNameQuery(context.TODO(), &metadata, packet)
		require.ErrorIs(t, err, os.ErrInvalid, name)
		require.Empty(t, metadata.Protocol, name)
	}

	t.Run("response with answer", func(t *testing.T) {
		queryMessage := new(mDNS.Msg).SetQuestion("google.com.", mDNS.TypeA)
		responseMessage := new(mDNS.Msg).SetReply(queryMessage)
		responseMessage.Answer = []mDNS.RR{
			&mDNS.TXT{
				Hdr: mDNS.RR_Header{Name: "google.com.", Rrtype: mDNS.TypeTXT, Class: mDNS.ClassINET, Ttl: 60},
				Txt: []string{"answer"},
			},
		}
		packet, err := responseMessage.Pack()
		require.NoError(t, err)
		var metadata adapter.InboundContext
		err = sniff.DomainNameQuery(context.TODO(), &metadata, packet)
		require.ErrorIs(t, err, os.ErrInvalid)
		require.Empty(t, metadata.Protocol)
	})

	t.Run("edns0 additional", func(t *testing.T) {
		message := new(mDNS.Msg).SetQuestion("google.com.", mDNS.TypeA)
		message.SetEdns0(4096, false)
		packet, err := message.Pack()
		require.NoError(t, err)
		var metadata adapter.InboundContext
		err = sniff.DomainNameQuery(context.TODO(), &metadata, packet)
		require.NoError(t, err)
		require.Equal(t, C.ProtocolDNS, metadata.Protocol)
	})

	t.Run("arbitrary bytes", func(t *testing.T) {
		for _, packet := range [][]byte{[]byte("GET / HTTP/1.1\r\n\r\n"), {1, 2, 3}} {
			var metadata adapter.InboundContext
			err := sniff.DomainNameQuery(context.TODO(), &metadata, packet)
			require.Error(t, err)
			require.Empty(t, metadata.Protocol)
		}
	})
}
