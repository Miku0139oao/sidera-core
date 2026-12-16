package box

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"
)

type debugHTTPTestLogger struct {
	access sync.Mutex
	errors []any
}

func (l *debugHTTPTestLogger) Trace(args ...any) {}
func (l *debugHTTPTestLogger) Debug(args ...any) {}
func (l *debugHTTPTestLogger) Info(args ...any)  {}
func (l *debugHTTPTestLogger) Warn(args ...any)  {}
func (l *debugHTTPTestLogger) Error(args ...any) {
	l.access.Lock()
	l.errors = append(l.errors, args...)
	l.access.Unlock()
}
func (l *debugHTTPTestLogger) Fatal(args ...any) {}
func (l *debugHTTPTestLogger) Panic(args ...any) {}

func (l *debugHTTPTestLogger) capturedErrors() []any {
	l.access.Lock()
	defer l.access.Unlock()
	return append([]any(nil), l.errors...)
}

var errDebugHTTPAccept = errors.New("debug listener accept failed")

type failingDebugHTTPListener struct{}

func (failingDebugHTTPListener) Accept() (net.Conn, error) { return nil, errDebugHTTPAccept }
func (failingDebugHTTPListener) Close() error              { return nil }
func (failingDebugHTTPListener) Addr() net.Addr            { return &net.TCPAddr{} }

func TestStartDebugHTTPServerUsesProvidedLogger(t *testing.T) {
	logger := &debugHTTPTestLogger{}
	server, err := startDebugHTTPServer(logger, option.DebugOptions{Listen: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	if server == nil {
		t.Fatal("debug HTTP server was not created")
	}
	err = server.Close()
	if err != nil && err != http.ErrServerClosed {
		t.Fatal(err)
	}

	disabled, err := startDebugHTTPServer(logger, option.DebugOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if disabled != nil {
		t.Fatal("disabled debug HTTP server should be nil")
	}
}

func TestServeDebugHTTPLogsNonClosedError(t *testing.T) {
	logger := &debugHTTPTestLogger{}
	serveDebugHTTP(&http.Server{}, failingDebugHTTPListener{}, logger)
	captured := logger.capturedErrors()
	if len(captured) == 0 {
		t.Fatal("debug HTTP serve error was not logged")
	}
	for _, arg := range captured {
		loggedErr, isError := arg.(error)
		if isError && errors.Is(loggedErr, errDebugHTTPAccept) && strings.Contains(loggedErr.Error(), "serve debug HTTP server") {
			return
		}
	}
	t.Fatalf("logger did not capture the debug HTTP serve error: %v", captured)
}
