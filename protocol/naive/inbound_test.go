package naive

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/logger"

	"github.com/stretchr/testify/require"
)

func newTestNaiveInbound(t *testing.T) *Inbound {
	t.Helper()
	inbound, err := NewInbound(t.Context(), nil, logger.NOP(), "test", option.NaiveInboundOptions{
		Users:   []auth.User{{Username: "user", Password: "password"}},
		Network: option.NetworkList("tcp"),
	})
	require.NoError(t, err)
	return inbound.(*Inbound)
}

func TestServeHTTPPlainRequestsReturnNotFound(t *testing.T) {
	server := httptest.NewServer(newTestNaiveInbound(t))
	defer server.Close()
	client := server.Client()
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		request, err := http.NewRequest(method, server.URL+"/", nil)
		require.NoError(t, err)
		response, err := client.Do(request)
		require.NoError(t, err)
		if method == http.MethodGet {
			body, readErr := io.ReadAll(response.Body)
			require.NoError(t, readErr)
			require.Contains(t, string(body), "404 page not found")
		}
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusNotFound, response.StatusCode)
	}
}

func TestServeHTTPConnectRequiresPadding(t *testing.T) {
	inbound := newTestNaiveInbound(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodConnect, "http://example.com:443", nil)
	request.Header.Set("Proxy-Authorization", "Basic dXNlcjpwYXNzd29yZA==")
	inbound.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code)
}

func TestServeHTTPRejectsOtherMethods(t *testing.T) {
	inbound := newTestNaiveInbound(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "http://example.com:443", nil)
	inbound.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusBadRequest, recorder.Code)
}
