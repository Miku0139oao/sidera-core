package common

import (
	"slices"
	"testing"

	"github.com/sagernet/sing/common/control"
)

func interfaceNames(interfaces []control.Interface) []string {
	names := make([]string, 0, len(interfaces))
	for _, networkInterface := range interfaces {
		names = append(names, networkInterface.Name)
	}
	return names
}

func TestExcludingInterfaceFinderNotifiesOnExclusionChange(t *testing.T) {
	source := control.NewDefaultInterfaceFinder()
	source.UpdateInterfaces([]control.Interface{{Index: 1, Name: "eth0"}, {Index: 2, Name: "wg0"}})
	finder := NewExcludingInterfaceFinder(source, "")
	if names := interfaceNames(finder.Interfaces()); !slices.Equal(names, []string{"eth0", "wg0"}) {
		t.Fatalf("interfaces before exclusion = %v", names)
	}
	var notified [][]string
	element := finder.RegisterInterfaceUpdateCallback(func(interfaces []control.Interface) {
		notified = append(notified, interfaceNames(interfaces))
	})

	ExcludeInterface(finder, "wg0")
	if len(notified) != 1 || !slices.Equal(notified[0], []string{"eth0"}) {
		t.Fatalf("notifications after exclusion = %v", notified)
	}
	if _, err := finder.ByIndex(2); err == nil {
		t.Fatal("excluded interface found by index")
	}

	source.UpdateInterfaces([]control.Interface{{Index: 2, Name: "wg0"}, {Index: 3, Name: "wlan0"}})
	if len(notified) != 2 || !slices.Equal(notified[1], []string{"wlan0"}) {
		t.Fatalf("notifications after update = %v", notified)
	}

	finder.UnregisterInterfaceUpdateCallback(element)
	finder.SetExcluded()
	source.UpdateInterfaces(nil)
	if len(notified) != 2 {
		t.Fatalf("unregistered callback was notified: %v", notified)
	}
}
