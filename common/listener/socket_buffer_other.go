//go:build !(darwin || dragonfly || freebsd || netbsd || openbsd)

package listener

import (
	C "github.com/Miku0139oao/sidera-core/constant"
)

func UDPSocketBufferSize() int {
	return C.UDPSocketBufferSize
}
