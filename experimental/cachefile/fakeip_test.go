package cachefile

import (
	"context"
	"net/netip"
	"path/filepath"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/common/logger"
)

func TestFakeIPStoreKeepsReassignedDomainMapping(t *testing.T) {
	cache := New(context.Background(), logger.NOP(), option.CacheFileOptions{
		Enabled:     true,
		Path:        filepath.Join(t.TempDir(), "cache.db"),
		StoreFakeIP: true,
	})
	if err := cache.Start(adapter.StartStateInitialize); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })

	addressA := netip.MustParseAddr("198.18.0.1")
	addressB := netip.MustParseAddr("198.18.0.2")
	for _, step := range []struct {
		address netip.Addr
		domain  string
	}{
		{addressA, "first.example"},
		{addressB, "second.example"},
		{addressB, "first.example"},
		{addressA, "third.example"},
	} {
		if err := cache.FakeIPStore(step.address, step.domain); err != nil {
			t.Fatal(err)
		}
	}

	firstAddress, loaded := cache.FakeIPLoadDomain("first.example", false)
	if !loaded || firstAddress != addressB {
		t.Fatalf("first.example = %v (loaded=%v), want %v", firstAddress, loaded, addressB)
	}
	thirdAddress, loaded := cache.FakeIPLoadDomain("third.example", false)
	if !loaded || thirdAddress != addressA {
		t.Fatalf("third.example = %v (loaded=%v), want %v", thirdAddress, loaded, addressA)
	}
	if domain, loaded := cache.FakeIPLoad(addressB); !loaded || domain != "first.example" {
		t.Fatalf("reverse lookup for B = %q (loaded=%v)", domain, loaded)
	}
	if domain, loaded := cache.FakeIPLoad(addressA); !loaded || domain != "third.example" {
		t.Fatalf("reverse lookup for A = %q (loaded=%v)", domain, loaded)
	}
}

func TestFakeIPResetSingleStack(t *testing.T) {
	cache := New(context.Background(), logger.NOP(), option.CacheFileOptions{
		Enabled:     true,
		Path:        filepath.Join(t.TempDir(), "cache.db"),
		StoreFakeIP: true,
	})
	if err := cache.Start(adapter.StartStateInitialize); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	address := netip.MustParseAddr("198.18.0.1")
	if err := cache.FakeIPStore(address, "old.example"); err != nil {
		t.Fatal(err)
	}
	if err := cache.FakeIPReset(); err != nil {
		t.Fatal(err)
	}
	if domain, loaded := cache.FakeIPLoad(address); loaded {
		t.Fatal("kept a mapping after reset: ", domain)
	}
}
