//go:build darwin && cgo

package certificate

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"runtime"
	"testing"
	"time"
)

func TestNewAppleAnchorsWriteBarrier(t *testing.T) {
	now := time.Now()
	var pemBytes []byte
	for index := int64(1); index <= 2; index++ {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{
			SerialNumber:          big.NewInt(index),
			Subject:               pkix.Name{CommonName: "Sidera Test Root"},
			NotBefore:             now.Add(-time.Hour),
			NotAfter:              now.Add(time.Hour),
			KeyUsage:              x509.KeyUsageCertSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
		der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		pemBytes = append(pemBytes, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	for range 32 {
		anchors, err := newAppleAnchors(pemBytes)
		if err != nil {
			t.Fatalf("newAppleAnchors: %v", err)
		}
		if anchors.Ref() == nil {
			anchors.Release()
			t.Fatal("newAppleAnchors returned nil anchors")
		}
		anchors.Release()
		runtime.GC()
	}
}
