//go:build with_utls

package tls

import (
	"net"
	"testing"

	utls "github.com/metacubex/utls"
	"github.com/stretchr/testify/require"
)

func buildUTLSTestHandshakeState(t *testing.T, id utls.ClientHelloID) *utls.UConn {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	uConn := utls.UClient(clientConn, &utls.Config{
		ServerName:         "example.com",
		InsecureSkipVerify: true, //nolint:gosec
	}, id)
	require.NoError(t, uConn.BuildHandshakeState())
	return uConn
}

func requireUTLSSupportsMLKEM(t *testing.T, uConn *utls.UConn) {
	t.Helper()
	var curves []utls.CurveID
	var keyShares []utls.KeyShare
	for _, extension := range uConn.Extensions {
		switch extension := extension.(type) {
		case *utls.SupportedCurvesExtension:
			curves = extension.Curves
		case *utls.KeyShareExtension:
			keyShares = extension.KeyShares
		}
	}
	require.Contains(t, curves, utls.X25519MLKEM768)
	require.NotEmpty(t, keyShares)
	mlkemIndex := -1
	x25519Index := -1
	for index, share := range keyShares {
		switch share.Group {
		case utls.X25519MLKEM768:
			mlkemIndex = index
			require.NotEmpty(t, share.Data)
		case utls.X25519:
			x25519Index = index
		}
	}
	require.NotEqual(t, -1, mlkemIndex, "missing X25519MLKEM768 key share")
	if x25519Index != -1 {
		require.Less(t, mlkemIndex, x25519Index, "X25519MLKEM768 key share must precede X25519")
	}
}

func TestRandomUTLSFingerprintSendsMLKEM(t *testing.T) {
	for _, id := range modernUTLSFingerprints {
		requireUTLSSupportsMLKEM(t, buildUTLSTestHandshakeState(t, id))
	}
	require.Contains(t, modernUTLSFingerprints, randomFingerprint)
	randomID, err := uTLSClientHelloID("random")
	require.NoError(t, err)
	require.Equal(t, randomFingerprint, randomID)
}

func TestRandomizedUTLSFingerprintAlwaysSendsMLKEM(t *testing.T) {
	for range 32 {
		// Each iteration must build a distinct randomized spec, so draw a
		// fresh seed instead of reusing the package-level one.
		id := randomizedFingerprint
		seed, err := utls.NewPRNGSeed()
		require.NoError(t, err)
		id.Seed = seed
		uConn := buildUTLSTestHandshakeState(t, id)
		require.NotNil(t, uConn.HandshakeState.State13.KeyShareKeys.MlkemEcdhe)
		require.NotNil(t, uConn.HandshakeState.State13.KeyShareKeys.Ecdhe)
		requireUTLSSupportsMLKEM(t, uConn)
	}
}
