package device

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing-tun"
)

func TestSelectInterfaceName(t *testing.T) {
	tests := []struct {
		name              string
		namePrefix        string
		previousName      string
		existing          map[string]bool
		calculatedName    string
		expectedName      string
		expectedExists    []string
		expectedCalculate int
	}{
		{
			name:           "reuses missing previous name",
			namePrefix:     "wg",
			previousName:   "sidera-test-missing0",
			existing:       map[string]bool{},
			calculatedName: "wg0",
			expectedName:   "sidera-test-missing0",
			expectedExists: []string{"sidera-test-missing0"},
		},
		{
			name:              "calculates when previous name exists",
			namePrefix:        "wg",
			previousName:      "eth0",
			existing:          map[string]bool{"eth0": true},
			calculatedName:    "wg0",
			expectedName:      "wg0",
			expectedExists:    []string{"eth0"},
			expectedCalculate: 1,
		},
		{
			name:              "calculates without previous name",
			namePrefix:        "ovpn",
			previousName:      "",
			existing:          map[string]bool{"ovpn0": true},
			calculatedName:    "ovpn1",
			expectedName:      "ovpn1",
			expectedCalculate: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var existsCalls []string
			var prefixCalls []string
			name := selectInterfaceName(test.namePrefix, test.previousName,
				func(name string) bool {
					existsCalls = append(existsCalls, name)
					return test.existing[name]
				},
				func(namePrefix string) string {
					prefixCalls = append(prefixCalls, namePrefix)
					return test.calculatedName
				},
			)
			if name != test.expectedName {
				t.Fatalf("expected name %q, got %q", test.expectedName, name)
			}
			if !slices.Equal(existsCalls, test.expectedExists) {
				t.Fatalf("expected interface lookups %v, got %v", test.expectedExists, existsCalls)
			}
			if len(prefixCalls) != test.expectedCalculate {
				t.Fatalf("expected %d name calculations, got %v", test.expectedCalculate, prefixCalls)
			}
			if test.expectedCalculate > 0 && prefixCalls[0] != test.namePrefix {
				t.Fatalf("expected name calculation with prefix %q, got %q", test.namePrefix, prefixCalls[0])
			}
		})
	}
}

func TestOpenTunNameSelectionHooks(t *testing.T) {
	tests := []struct {
		name             string
		explicitName     string
		previousName     string
		existing         map[string]bool
		calculatedName   string
		expectedName     string
		expectNameLookup bool
		expectCalculate  bool
	}{
		{
			name:           "keeps explicit name",
			explicitName:   "sidera-test-wg-name",
			previousName:   "sidera-test-missing0",
			existing:       map[string]bool{},
			calculatedName: "wg0",
			expectedName:   "sidera-test-wg-name",
		},
		{
			name:             "reuses missing previous name",
			previousName:     "sidera-test-missing0",
			existing:         map[string]bool{},
			calculatedName:   "wg0",
			expectedName:     "sidera-test-missing0",
			expectNameLookup: true,
		},
		{
			name:             "calculates when previous name exists",
			previousName:     "eth0",
			existing:         map[string]bool{"eth0": true},
			calculatedName:   "wg0",
			expectedName:     "wg0",
			expectNameLookup: true,
			expectCalculate:  true,
		},
		{
			name:            "calculates without previous name",
			existing:        map[string]bool{},
			calculatedName:  "tun0",
			expectedName:    "tun0",
			expectCalculate: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lookupCalls := 0
			calculateCalls := 0
			openedName := ""
			options := &tun.Options{Name: test.explicitName}
			_, err := openTun(options, "wg", test.previousName, tunNameHooks{
				interfaceExists: func(name string) bool {
					lookupCalls++
					return test.existing[name]
				},
				calculateName: func(namePrefix string) string {
					calculateCalls++
					return test.calculatedName
				},
				open: func(options tun.Options) (tun.Tun, error) {
					openedName = options.Name
					return nil, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if options.Name != test.expectedName {
				t.Fatalf("expected name %q, got %q", test.expectedName, options.Name)
			}
			if openedName != test.expectedName {
				t.Fatalf("expected device opened with name %q, got %q", test.expectedName, openedName)
			}
			if (lookupCalls > 0) != test.expectNameLookup || lookupCalls > 1 {
				t.Fatalf("expected name lookups %v, got %d", test.expectNameLookup, lookupCalls)
			}
			if (calculateCalls > 0) != test.expectCalculate || calculateCalls > 1 {
				t.Fatalf("expected name calculations %v, got %d", test.expectCalculate, calculateCalls)
			}
		})
	}
}

func TestOpenTunConcurrentNaming(t *testing.T) {
	// Simulate a host: CalculateInterfaceName scans existing interfaces and
	// opening a TUN makes its name appear. The second caller must not choose a
	// name until the first caller has opened its interface and returned.
	var registryAccess sync.Mutex
	registry := make(map[string]bool)
	interfaceExists := func(name string) bool {
		registryAccess.Lock()
		defer registryAccess.Unlock()
		return registry[name]
	}
	calculateName := func(namePrefix string) string {
		registryAccess.Lock()
		defer registryAccess.Unlock()
		for index := 0; ; index++ {
			name := fmt.Sprintf("%s%d", namePrefix, index)
			if !registry[name] {
				return name
			}
		}
	}
	openDevice := func(options tun.Options) (tun.Tun, error) {
		registryAccess.Lock()
		registry[options.Name] = true
		registryAccess.Unlock()
		return nil, nil
	}
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseFirstOnce sync.Once
	releaseFirstCall := func() {
		releaseFirstOnce.Do(func() {
			close(releaseFirst)
		})
	}
	defer releaseFirstCall()

	firstOptions := &tun.Options{}
	firstDone := make(chan error, 1)
	go func() {
		_, err := openTun(firstOptions, "wg", "", tunNameHooks{
			interfaceExists: interfaceExists,
			calculateName: func(namePrefix string) string {
				name := calculateName(namePrefix)
				close(firstEntered)
				<-releaseFirst
				return name
			},
			open: openDevice,
		})
		firstDone <- err
	}()
	select {
	case <-firstEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("first OpenTun call did not enter naming")
	}

	secondEntered := make(chan struct{})
	secondOptions := &tun.Options{}
	secondDone := make(chan error, 1)
	go func() {
		_, err := openTun(secondOptions, "wg", "", tunNameHooks{
			interfaceExists: interfaceExists,
			calculateName: func(namePrefix string) string {
				close(secondEntered)
				return calculateName(namePrefix)
			},
			open: openDevice,
		})
		secondDone <- err
	}()
	select {
	case <-secondEntered:
		t.Fatal("second OpenTun call entered naming before the first call returned")
	case <-time.After(100 * time.Millisecond):
	}
	releaseFirstCall()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first OpenTun call did not return")
	}
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second OpenTun call did not return")
	}
	if firstOptions.Name != "wg0" {
		t.Fatalf("expected first auto name wg0, got %q", firstOptions.Name)
	}
	if secondOptions.Name != "wg1" {
		t.Fatalf("expected second auto name wg1, got %q", secondOptions.Name)
	}
}
