package common

import (
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/sagernet/sing/common/control"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/x/list"
)

var errInterfaceExcluded = E.New("network interface is excluded")

// ExcludingInterfaceFinder hides named interfaces from an InterfaceFinder.
//
// UDP NAT used to take an explicit excluded-interface list; from sing-tun v0.9
// it discovers its egress interfaces through the finder alone. Endpoints that
// must not send tunnel traffic out of their own interface wrap the finder in
// this adapter and keep their egress table limited to the other interfaces.
//
// The name of a system interface is only known once it has been opened, which
// happens after the NAT is created, so the exclusion can be changed at runtime.
type ExcludingInterfaceFinder struct {
	finder  control.InterfaceFinder
	exclude atomic.Pointer[[]string]
	// notifyAccess is held while callbacks run. Users register and unregister
	// with their own lock held, which their callback also takes, so that must
	// only need callbackAccess.
	notifyAccess   sync.Mutex
	callbackAccess sync.Mutex
	callbacks      map[*list.Element[control.InterfaceUpdateCallback]]control.InterfaceUpdateCallback
}

// NewExcludingInterfaceFinder creates a finder that excludes the configured name
// of a tunnel, which is empty if it is assigned when the interface is opened.
func NewExcludingInterfaceFinder(finder control.InterfaceFinder, name string) *ExcludingInterfaceFinder {
	excludingFinder := &ExcludingInterfaceFinder{
		finder:    finder,
		callbacks: make(map[*list.Element[control.InterfaceUpdateCallback]]control.InterfaceUpdateCallback),
	}
	if name != "" {
		excludingFinder.exclude.Store(&[]string{name})
	}
	return excludingFinder
}

// SetExcluded replaces the excluded interface names and hands the newly
// filtered interfaces to every registered callback.
func (f *ExcludingInterfaceFinder) SetExcluded(names ...string) {
	names = slices.Clone(names)
	f.notifyAccess.Lock()
	defer f.notifyAccess.Unlock()
	f.exclude.Store(&names)
	f.callbackAccess.Lock()
	callbacks := make([]control.InterfaceUpdateCallback, 0, len(f.callbacks))
	for _, callback := range f.callbacks {
		callbacks = append(callbacks, callback)
	}
	f.callbackAccess.Unlock()
	interfaces := f.Interfaces()
	for _, callback := range callbacks {
		callback(interfaces)
	}
}

// ExcludeInterface excludes an opened tunnel interface if the finder supports it.
func ExcludeInterface(finder control.InterfaceFinder, name string) {
	if excludingFinder, isExcluding := finder.(*ExcludingInterfaceFinder); isExcluding {
		excludingFinder.SetExcluded(name)
	}
}

func (f *ExcludingInterfaceFinder) isExcluded(name string) bool {
	exclude := f.exclude.Load()
	return exclude != nil && slices.Contains(*exclude, name)
}

func (f *ExcludingInterfaceFinder) filtered(interfaces []control.Interface) []control.Interface {
	if len(interfaces) == 0 {
		return interfaces
	}
	result := make([]control.Interface, 0, len(interfaces))
	for _, networkInterface := range interfaces {
		if f.isExcluded(networkInterface.Name) {
			continue
		}
		result = append(result, networkInterface)
	}
	return result
}

func (f *ExcludingInterfaceFinder) Update() error {
	return f.finder.Update()
}

func (f *ExcludingInterfaceFinder) Interfaces() []control.Interface {
	return f.filtered(f.finder.Interfaces())
}

func (f *ExcludingInterfaceFinder) ByName(name string) (*control.Interface, error) {
	if f.isExcluded(name) {
		return nil, errInterfaceExcluded
	}
	return f.finder.ByName(name)
}

func (f *ExcludingInterfaceFinder) ByIndex(index int) (*control.Interface, error) {
	networkInterface, err := f.finder.ByIndex(index)
	if err != nil {
		return nil, err
	}
	if f.isExcluded(networkInterface.Name) {
		return nil, errInterfaceExcluded
	}
	return networkInterface, nil
}

func (f *ExcludingInterfaceFinder) ByAddr(addr netip.Addr) (*control.Interface, error) {
	networkInterface, err := f.finder.ByAddr(addr)
	if err != nil {
		return nil, err
	}
	if f.isExcluded(networkInterface.Name) {
		return nil, errInterfaceExcluded
	}
	return networkInterface, nil
}

func (f *ExcludingInterfaceFinder) RegisterInterfaceUpdateCallback(callback control.InterfaceUpdateCallback) *list.Element[control.InterfaceUpdateCallback] {
	// Filtering and delivery share notifyAccess so that an update filtered with
	// a previous exclusion can never overwrite the result of SetExcluded.
	element := f.finder.RegisterInterfaceUpdateCallback(func(interfaces []control.Interface) {
		f.notifyAccess.Lock()
		defer f.notifyAccess.Unlock()
		callback(f.filtered(interfaces))
	})
	f.callbackAccess.Lock()
	defer f.callbackAccess.Unlock()
	f.callbacks[element] = callback
	return element
}

func (f *ExcludingInterfaceFinder) UnregisterInterfaceUpdateCallback(element *list.Element[control.InterfaceUpdateCallback]) {
	f.finder.UnregisterInterfaceUpdateCallback(element)
	f.callbackAccess.Lock()
	defer f.callbackAccess.Unlock()
	delete(f.callbacks, element)
}
