package box

import (
	"net/http"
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
