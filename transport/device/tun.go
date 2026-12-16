package device

import (
	"net"
	"sync"

	"github.com/sagernet/sing-tun"
)

var autoNameAccess sync.Mutex

// tunNameHooks are the platform lookups OpenTun performs to resolve an
// automatic interface name and open the adapter. Tests replace them to
// exercise naming on every platform without creating a real interface.
type tunNameHooks struct {
	interfaceExists func(name string) bool
	calculateName   func(namePrefix string) string
	open            func(options tun.Options) (tun.Tun, error)
}

func OpenTun(options *tun.Options, namePrefix, previousName string) (tun.Tun, error) {
	return openTun(options, namePrefix, previousName, tunNameHooks{
		interfaceExists: func(name string) bool {
			_, err := net.InterfaceByName(name)
			return err == nil
		},
		calculateName: tun.CalculateInterfaceName,
		open: func(options tun.Options) (tun.Tun, error) {
			return tun.New(options)
		},
	})
}

func openTun(options *tun.Options, namePrefix, previousName string, hooks tunNameHooks) (tun.Tun, error) {
	if options.Name == "" {
		autoNameAccess.Lock()
		defer autoNameAccess.Unlock()
		options.Name = selectInterfaceName(namePrefix, previousName, hooks.interfaceExists, hooks.calculateName)
	}
	return hooks.open(*options)
}

// selectInterfaceName picks the automatic interface name: it reuses
// previousName when that interface no longer exists, otherwise it calculates a
// new name from namePrefix.
func selectInterfaceName(namePrefix, previousName string, interfaceExists func(name string) bool, calculateName func(namePrefix string) string) string {
	if previousName != "" && !interfaceExists(previousName) {
		return previousName
	}
	return calculateName(namePrefix)
}
