package sniff_test

import (
	"context"
	"crypto"
	"crypto/aes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"os"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/sniff"
	"github.com/Miku0139oao/sidera-core/common/sniff/internal/qtls"
	C "github.com/Miku0139oao/sidera-core/constant"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/hkdf"
)

func appendQUICVarint(b []byte, value uint64) []byte {
	switch {
	case value < 1<<6:
		return append(b, byte(value))
	case value < 1<<14:
		return binary.BigEndian.AppendUint16(b, uint16(value)|0x4000)
	case value < 1<<30:
		return append(b, byte(value>>24)|0x80, byte(value>>16), byte(value>>8), byte(value))
	default:
		return append(b, byte(value>>56)|0xc0,
			byte(value>>48), byte(value>>40), byte(value>>32),
			byte(value>>24), byte(value>>16), byte(value>>8), byte(value))
	}
}

// quicInitialClientHelloPacket builds a deterministic QUIC v1 Initial packet
// carrying a single ClientHello handshake message with the given SNI.
func quicInitialClientHelloPacket(t *testing.T, serverName string, extraExtensions ...uint16) []byte {
	t.Helper()
	record := tlsClientHelloRecordExt(serverName, []uint16{tls.VersionTLS13}, extraExtensions...)
	handshake := record[5:]

	plaintext := []byte{0x06, 0x00}
	plaintext = appendQUICVarint(plaintext, uint64(len(handshake)))
	plaintext = append(plaintext, handshake...)
	// Padding frames keep the payload long enough for header protection sampling.
	plaintext = append(plaintext, make([]byte, 24)...)

	destConnID := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	initialSecret := hkdf.Extract(sha256.New, destConnID, qtls.SaltV1)
	secret := qtls.HKDFExpandLabel(crypto.SHA256, initialSecret, nil, "client in", sha256.Size)
	key := qtls.HKDFExpandLabel(crypto.SHA256, secret, nil, qtls.HKDFLabelKeyV1, 16)
	iv := qtls.HKDFExpandLabel(crypto.SHA256, secret, nil, qtls.HKDFLabelIVV1, 12)
	hpKey := qtls.HKDFExpandLabel(crypto.SHA256, secret, nil, qtls.HKDFLabelHeaderProtectionV1, 16)

	header := []byte{0xc0}
	header = binary.BigEndian.AppendUint32(header, qtls.Version1)
	header = append(header, byte(len(destConnID)))
	header = append(header, destConnID...)
	header = append(header, 0) // source connection ID length
	header = append(header, 0) // token length
	header = appendQUICVarint(header, uint64(1+len(plaintext)+16))
	header = append(header, 0) // packet number 0

	aead := qtls.AEADAESGCMTLS13(key, iv)
	nonce := make([]byte, aead.NonceSize())
	ciphertext := aead.Seal(nil, nonce, plaintext, header)
	packet := append(append([]byte(nil), header...), ciphertext...)

	// The header protection sample starts at the packet number offset + 4.
	// The single byte packet number directly follows the length field, so the
	// sample begins at ciphertext offset 3.
	block, err := aes.NewCipher(hpKey)
	require.NoError(t, err)
	mask := make([]byte, aes.BlockSize)
	block.Encrypt(mask, ciphertext[3:19])
	packetNumberOffset := len(header) - 1
	packet[0] ^= mask[0] & 0x0f
	packet[packetNumberOffset] ^= mask[1]
	return packet
}

func TestQUICClientHelloKeepsReverseMappedDomain(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		server   string
		expected string
	}{
		{name: "empty-sni", server: "", expected: "kept.example"},
		{name: "ipv4-literal", server: "192.0.2.10", expected: "kept.example"},
		{name: "ipv6-literal", server: "2001:db8::10", expected: "kept.example"},
		{name: "hostname", server: "override.example", expected: "override.example"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			packet := quicInitialClientHelloPacket(t, tc.server)
			metadata := adapter.InboundContext{Domain: "kept.example"}
			err := sniff.QUICClientHello(context.Background(), &metadata, packet)
			require.NoError(t, err)
			require.Equal(t, C.ProtocolQUIC, metadata.Protocol)
			require.Equal(t, tc.expected, metadata.Domain)
		})
	}
}

func TestQUICClientHelloECHPublicNameGuard(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		server   string
		ech      bool
		expected string
	}{
		{name: "ech-public-name", server: "public.example", ech: true, expected: "mapped.example"},
		{name: "public-name-without-ech-extension", server: "public.example", ech: false, expected: "public.example"},
		{name: "ech-different-sni", server: "other.example", ech: true, expected: "other.example"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var packet []byte
			if tc.ech {
				packet = quicInitialClientHelloPacket(t, tc.server, 0xfe0d)
			} else {
				packet = quicInitialClientHelloPacket(t, tc.server)
			}
			metadata := adapter.InboundContext{Domain: "mapped.example", ECHPublicName: "public.example"}
			err := sniff.QUICClientHello(context.Background(), &metadata, packet)
			require.NoError(t, err)
			require.Equal(t, C.ProtocolQUIC, metadata.Protocol)
			require.Equal(t, tc.expected, metadata.Domain)
		})
	}
}

// The packet length is a QUIC variable-length integer. The old bounds check
// `hdrLen+int(packetLen) > len(packet)` truncated packetLen to int on 32-bit
// platforms, so only the "varint8-low32-in-packet" vector tells the old and
// fixed checks apart, and only when built for a 32-bit architecture (e.g.
// GOARCH=386); on 64-bit platforms both checks reject every vector.
func TestQUICClientHelloRejectsOversizedPacketLength(t *testing.T) {
	t.Parallel()
	prefix := []byte{0xc0}
	prefix = binary.BigEndian.AppendUint32(prefix, qtls.Version1)
	prefix = append(prefix, 8)
	prefix = append(prefix, 1, 2, 3, 4, 5, 6, 7, 8)
	prefix = append(prefix, 0) // source connection ID length
	prefix = append(prefix, 0) // token length
	cases := map[string][]byte{
		"varint4-max": {0xff, 0xff, 0xff, 0xff},
		"varint8-max": {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		// 0x100000020: the low 32 bits (0x20 = 32) fit in the 40 bytes left
		// after the header, so the old check accepted it when int is 32 bits.
		"varint8-low32-in-packet": {0xc0, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x20},
	}
	for name, length := range cases {
		packet := append(append([]byte(nil), prefix...), length...)
		packet = append(packet, make([]byte, 32)...)
		var metadata adapter.InboundContext
		err := sniff.QUICClientHello(context.Background(), &metadata, packet)
		require.ErrorIs(t, err, os.ErrInvalid, name)
		require.Empty(t, metadata.Protocol, name)
	}
}
