//go:build windows

package device

import (
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/sagernet/sing-tun"
)

// sing-tun rejects a non-zero FileDescriptor on Windows before creating an adapter.
func newOpenTunTestOptions(name string) *tun.Options {
	return &tun.Options{Name: name, FileDescriptor: 1}
}

func TestOpenTunReusesMissingPreviousName(t *testing.T) {
	options := newOpenTunTestOptions("")
	_, _ = OpenTun(options, "wg", "sidera-test-missing0")
	if options.Name != "sidera-test-missing0" {
		t.Fatalf("expected previous name to be reused, got %q", options.Name)
	}
}

func TestOpenTunCalculatesNameWhenPreviousExists(t *testing.T) {
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	if len(interfaces) == 0 {
		t.Skip("no existing interface to test name conflict")
	}
	expectedName := tun.CalculateInterfaceName("wg")
	options := newOpenTunTestOptions("")
	_, _ = OpenTun(options, "wg", interfaces[0].Name)
	if options.Name != expectedName {
		t.Fatalf("expected calculated name %q, got %q", expectedName, options.Name)
	}
	if !strings.HasPrefix(options.Name, "wg") {
		t.Fatalf("expected name prefix wg, got %q", options.Name)
	}
}

func TestOpenTunKeepsExplicitName(t *testing.T) {
	options := newOpenTunTestOptions("sidera-test-wg-name")
	_, _ = OpenTun(options, "wg", "sidera-test-missing0")
	if options.Name != "sidera-test-wg-name" {
		t.Fatalf("expected explicit name to be kept, got %q", options.Name)
	}
}

func TestOpenTunConcurrentNaming(t *testing.T) {
	names := make([]string, 8)
	var group sync.WaitGroup
	for index := range names {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			options := newOpenTunTestOptions("")
			_, _ = OpenTun(options, "wg", "")
			names[index] = options.Name
		}(index)
	}
	group.Wait()
	for index, name := range names {
		if name == "" {
			t.Fatalf("expected name for call %d", index)
		}
	}
}
