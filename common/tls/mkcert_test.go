package tls

import (
	"crypto/x509"
	"encoding/pem"
	"net"
	"testing"
	"time"
)

func TestGenerateCertificateSANs(t *testing.T) {
	now := time.Now()
	testCases := []struct {
		name        string
		serverName  string
		wantIPs     []net.IP
		wantDNSName []string
		checkHost   bool
	}{
		{
			name:       "ipv4",
			serverName: "192.0.2.1",
			wantIPs:    []net.IP{net.ParseIP("192.0.2.1")},
			checkHost:  true,
		},
		{
			name:       "ipv6",
			serverName: "2001:db8::1",
			wantIPs:    []net.IP{net.ParseIP("2001:db8::1")},
			checkHost:  true,
		},
		{
			name:        "dns",
			serverName:  "example.com",
			wantDNSName: []string{"example.com"},
			checkHost:   true,
		},
		{
			name:        "empty",
			serverName:  "",
			wantDNSName: []string{""},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, publicKeyPem, err := GenerateCertificate(nil, nil, func() time.Time { return now }, testCase.serverName, now.Add(time.Hour))
			if err != nil {
				t.Fatalf("generate certificate: %v", err)
			}
			block, _ := pem.Decode(publicKeyPem)
			if block == nil {
				t.Fatal("decode certificate PEM")
			}
			certificate, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				t.Fatalf("parse certificate: %v", err)
			}
			if len(certificate.IPAddresses) != len(testCase.wantIPs) {
				t.Fatalf("IPAddresses = %v, want %v", certificate.IPAddresses, testCase.wantIPs)
			}
			for index, wantIP := range testCase.wantIPs {
				if !certificate.IPAddresses[index].Equal(wantIP) {
					t.Fatalf("IPAddresses[%d] = %v, want %v", index, certificate.IPAddresses[index], wantIP)
				}
			}
			if len(certificate.DNSNames) != len(testCase.wantDNSName) {
				t.Fatalf("DNSNames = %v, want %v", certificate.DNSNames, testCase.wantDNSName)
			}
			for index, wantName := range testCase.wantDNSName {
				if certificate.DNSNames[index] != wantName {
					t.Fatalf("DNSNames[%d] = %q, want %q", index, certificate.DNSNames[index], wantName)
				}
			}
			if testCase.checkHost {
				if err = certificate.VerifyHostname(testCase.serverName); err != nil {
					t.Fatalf("VerifyHostname(%q): %v", testCase.serverName, err)
				}
			}
		})
	}
}
