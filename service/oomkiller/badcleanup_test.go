//go:build badlinkname && !goexperiment.jsonv2

package oomkiller

import (
	stdJSON "encoding/json"
	"sync"
	"testing"

	singJSON "github.com/sagernet/sing/common/json"
)

func countSyncMapEntries(cache *sync.Map) int {
	count := 0
	cache.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

type badCleanupTestPayload struct {
	Name  string `json:"name"`
	Value int    `json:"value"`
}

func TestBadCleanupClearsJSONCaches(t *testing.T) {
	payload := badCleanupTestPayload{Name: "sidera", Value: 1}
	_, err := stdJSON.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	_, err = singJSON.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	caches := []struct {
		name  string
		cache *sync.Map
	}{
		{name: "jsonEncoderCache", cache: &jsonEncoderCache},
		{name: "jsonFieldCache", cache: &jsonFieldCache},
		{name: "contextJSONEncoderCache", cache: &contextJSONEncoderCache},
		{name: "contextJSONFieldCache", cache: &contextJSONFieldCache},
	}
	for _, testCase := range caches {
		if countSyncMapEntries(testCase.cache) == 0 {
			t.Fatalf("%s was not populated", testCase.name)
		}
	}
	badCleanup()
	for _, testCase := range caches {
		if count := countSyncMapEntries(testCase.cache); count != 0 {
			t.Fatalf("%s still has %d entries after badCleanup", testCase.name, count)
		}
	}
}
