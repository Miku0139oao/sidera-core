package cachefile

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
)

func startTestCacheFile(t *testing.T, path string) *CacheFile {
	t.Helper()
	cache := New(context.Background(), log.NewNOPFactory().Logger(), option.CacheFileOptions{Path: path, StoreDNS: true, StoreFakeIP: true})
	for _, stage := range adapter.ListStartStages {
		if err := cache.Start(stage); err != nil {
			t.Fatal(err)
		}
	}
	return cache
}

func TestCloseDrainsFullPersistenceQueueInTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	cache := startTestCacheFile(t, path)
	const count = 1000
	expireAt := time.Now().Add(time.Hour)
	// bbolt refuses this key, which must not affect the other entries.
	cache.SaveDNSCacheAsync("transport", strings.Repeat("x", 40_000), 1, []byte("value"), expireAt, nil)
	for index := range count {
		cache.SaveDNSCacheAsync("transport", fmt.Sprintf("%d.example", index), 1, fmt.Appendf(nil, "value-%d", index), expireAt, nil)
	}
	cache.FakeIPStoreAsync(netip.MustParseAddr("198.18.0.1"), "fake.example", nil)
	start := time.Now()
	_ = cache.Close()
	t.Log("drained in ", time.Since(start))

	cache = startTestCacheFile(t, path)
	defer cache.Close()
	for index := range count {
		value, _, loaded := cache.LoadDNSCache("transport", fmt.Sprintf("%d.example", index), 1)
		if !loaded || string(value) != fmt.Sprintf("value-%d", index) {
			t.Fatalf("entry %d = %q, loaded %v", index, value, loaded)
		}
	}
	if domain, loaded := cache.FakeIPLoad(netip.MustParseAddr("198.18.0.1")); !loaded || domain != "fake.example" {
		t.Fatalf("FakeIP domain = %q, loaded %v", domain, loaded)
	}
}

func TestRecoveredSaveErrorDoesNotFailClose(t *testing.T) {
	saved := make(chan struct{}, 2)
	calls := 0
	cache := newPersistenceTestCache(t, func(persistenceItem) error {
		calls++
		defer func() { saved <- struct{}{} }()
		if calls == 1 {
			return errors.New("disk is full")
		}
		return nil
	})
	for _, name := range []string{"first", "second"} {
		cache.SaveDNSCacheAsync("transport", name, 1, []byte("value"), time.Now().Add(time.Hour), nil)
		<-saved
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
}
