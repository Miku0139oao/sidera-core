//go:build !amd64

package tsubasa

func fecAdd(dst, src []byte, c byte) {
	mul := &fecMul[c]
	for i, b := range src {
		dst[i] ^= mul[b]
	}
}
