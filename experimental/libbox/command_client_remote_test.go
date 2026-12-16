package libbox

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewRemoteConnection(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		for _, testCase := range []struct {
			url    string
			target string
		}{
			{url: "http://example.com:8080", target: "example.com:8080"},
			{url: "http://example.com", target: "example.com:80"},
			{url: "https://example.com", target: "example.com:443"},
			{url: "example.com:8080", target: "example.com:8080"},
		} {
			connection, err := newRemoteConnection(&RemoteConnectionOptions{URL: testCase.url})
			require.NoError(t, err, testCase.url)
			require.Equal(t, testCase.target, connection.target, testCase.url)
			require.NotEmpty(t, connection.dialOptions, testCase.url)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		_, err := newRemoteConnection(nil)
		require.Error(t, err)
		_, err = newRemoteConnection(&RemoteConnectionOptions{URL: "ftp://example.com"})
		require.ErrorContains(t, err, "unsupported server URL scheme")
		_, err = newRemoteConnection(&RemoteConnectionOptions{URL: "http://"})
		require.ErrorContains(t, err, "missing host")
	})
}
