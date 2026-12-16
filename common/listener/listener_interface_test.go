package listener

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/option"

	"github.com/stretchr/testify/require"
)

func TestBindInterfaceFuncInNetworkNamespace(t *testing.T) {
	// Inside a network namespace the interface index must be resolved by name
	// in the namespace itself, so the bind func must not depend on the host
	// interface finder. The listener intentionally has no NetworkManager
	// service in its context; building the func must not dereference it.
	listener := &Listener{
		ctx: context.Background(),
		listenOptions: option.ListenOptions{
			BindInterface: "dummy0",
			NetNs:         "test",
		},
	}
	bindFunc := listener.bindInterfaceFunc()
	require.NotNil(t, bindFunc)
}
