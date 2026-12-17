package tor

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"

	"github.com/cretz/bine/process"
)

type recordingLogger struct {
	mu    sync.Mutex
	lines []string
}

func (l *recordingLogger) append(prefix string, args ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, prefix+fmt.Sprint(args...))
	l.mu.Unlock()
}

func (l *recordingLogger) contains(substr string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, substr) {
			return true
		}
	}
	return false
}

func (l *recordingLogger) Trace(args ...any) { l.append("trace: ", args...) }
func (l *recordingLogger) Debug(args ...any) { l.append("debug: ", args...) }
func (l *recordingLogger) Info(args ...any)  { l.append("info: ", args...) }
func (l *recordingLogger) Warn(args ...any)  { l.append("warn: ", args...) }
func (l *recordingLogger) Error(args ...any) { l.append("error: ", args...) }
func (l *recordingLogger) Fatal(args ...any) { l.append("fatal: ", args...) }
func (l *recordingLogger) Panic(args ...any) { l.append("panic: ", args...) }
func (l *recordingLogger) TraceContext(ctx context.Context, args ...any) {
	l.append("trace: ", args...)
}

func (l *recordingLogger) DebugContext(ctx context.Context, args ...any) {
	l.append("debug: ", args...)
}

func (l *recordingLogger) InfoContext(ctx context.Context, args ...any) {
	l.append("info: ", args...)
}

func (l *recordingLogger) WarnContext(ctx context.Context, args ...any) {
	l.append("warn: ", args...)
}

func (l *recordingLogger) ErrorContext(ctx context.Context, args ...any) {
	l.append("error: ", args...)
}

func (l *recordingLogger) FatalContext(ctx context.Context, args ...any) {
	l.append("fatal: ", args...)
}

func (l *recordingLogger) PanicContext(ctx context.Context, args ...any) {
	l.append("panic: ", args...)
}

// TestTorHelperProcess acts as a fake tor executable speaking the control
// protocol. It never reports bootstrap completion and sends a log event only
// after the control commands have been answered.
func TestTorHelperProcess(t *testing.T) {
	if os.Getenv("SIDERA_TEST_TOR_HELPER") != "1" {
		t.Skip("helper process invoked by TestTorOutboundStartDoesNotWaitForBootstrap")
	}
	args := flag.Args()
	var controlPortFile string
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--ControlPortWriteToFile" {
			controlPortFile = args[i+1]
		}
	}
	if controlPortFile == "" {
		t.Fatal("missing --ControlPortWriteToFile argument")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	err = os.WriteFile(controlPortFile, []byte(fmt.Sprintf("PORT=127.0.0.1:%d\n", port)), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	var writeMu sync.Mutex
	writeRaw := func(data string) {
		writeMu.Lock()
		defer writeMu.Unlock()
		_, _ = conn.Write([]byte(data))
	}
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			os.Exit(0)
		}
		line = strings.TrimRight(line, "\r\n")
		cmd, arg, _ := strings.Cut(line, " ")
		switch cmd {
		case "PROTOCOLINFO":
			writeRaw("250-PROTOCOLINFO 1\r\n250-AUTH METHODS=NULL\r\n250-VERSION Tor=\"0.4.8.0\"\r\n250 OK\r\n")
		case "AUTHENTICATE":
			writeRaw("250 OK\r\n")
		case "SETEVENTS", "RESETCONF", "SETCONF":
			writeRaw("250 OK\r\n")
		case "GETINFO":
			if arg == "net/listeners/socks" {
				writeRaw("250-net/listeners/socks=127.0.0.1:9\r\n250 OK\r\n")
				go func() {
					time.Sleep(200 * time.Millisecond)
					writeRaw("650 INFO tor log line after start\r\n")
				}()
			} else {
				writeRaw("250 OK\r\n")
			}
		case "SIGNAL":
			writeRaw("250 OK\r\n")
		case "QUIT":
			writeRaw("250 closing connection\r\n")
			_ = conn.Close()
			os.Exit(0)
		}
	}
}

func TestTorOutboundStartDoesNotWaitForBootstrap(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("bine Tor.Close races with its fixed 300ms process-exit wait under -race")
	}
	ctx := t.Context()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	recorder := &recordingLogger{}
	outbound, err := NewOutbound(ctx, nil, recorder, "tor-test", option.TorOutboundOptions{
		DataDirectory: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	torOutbound := outbound.(*Outbound)
	torOutbound.startConf.ProcessCreator = process.CmdCreatorFunc(func(ctx context.Context, args ...string) (*exec.Cmd, error) {
		cmdArgs := append([]string{"-test.run=^TestTorHelperProcess$", "--"}, args...)
		cmd := exec.CommandContext(ctx, exe, cmdArgs...)
		cmd.Env = append(os.Environ(), "SIDERA_TEST_TOR_HELPER=1")
		return cmd, nil
	})
	err = torOutbound.Start(adapter.StartStateInitialize)
	if err != nil {
		t.Fatal(err)
	}
	startDone := make(chan error, 1)
	go func() {
		startDone <- torOutbound.Start(adapter.StartStateStart)
	}()
	select {
	case err = <-startDone:
		if err != nil {
			t.Fatalf("start failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("tor outbound Start is still waiting for bootstrap")
	}
	deadline := time.Now().Add(5 * time.Second)
	for !recorder.contains("tor log line after start") {
		if time.Now().After(deadline) {
			t.Fatal("log line emitted after start was not logged")
		}
		time.Sleep(20 * time.Millisecond)
	}
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- torOutbound.Close()
	}()
	select {
	case err = <-closeDone:
		if err != nil {
			t.Fatalf("close failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("tor outbound Close did not return")
	}
}
