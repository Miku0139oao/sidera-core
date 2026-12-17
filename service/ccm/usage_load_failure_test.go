package ccm

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

type usageTestDNSTransportManager struct {
	adapter.DNSTransportManager
}

func (usageTestDNSTransportManager) Transports() []adapter.DNSTransport { return nil }
func (usageTestDNSTransportManager) Default() adapter.DNSTransport      { return nil }

const existingUsageHistory = `{
  "last_updated": "2026-12-01T00:00:00Z",
  "combinations": [
    {
      "model": "claude-sonnet-4-5",
      "context_window": 200000,
      "total": {
        "request_count": 3,
        "messages_count": 3,
        "input_tokens": 100,
        "output_tokens": 50
      },
      "by_user": {
        "alice": {
          "request_count": 3,
          "messages_count": 3,
          "input_tokens": 100,
          "output_tokens": 50
        }
      }
    }
  ]
}
`

func writeUsageHistory(t *testing.T) (string, []byte) {
	t.Helper()
	usagesPath := filepath.Join(t.TempDir(), "usages.json")
	err := os.WriteFile(usagesPath, []byte(existingUsageHistory), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	return usagesPath, []byte(existingUsageHistory)
}

func assertUsageHistoryPreserved(t *testing.T, usagesPath string, original []byte) {
	t.Helper()
	content, err := os.ReadFile(usagesPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, original) {
		t.Fatalf("usage file was overwritten: %q", content)
	}
}

func writeTestCredentials(t *testing.T) string {
	t.Helper()
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	err := os.WriteFile(credentialPath, []byte(`{"claudeAiOauth":{"accessToken":"a","refreshToken":"b","expiresAt":9999999999999}}`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	return credentialPath
}

func TestStartDisablesUsageTrackingOnLoadFailure(t *testing.T) {
	logger := log.NewNOPFactory().Logger()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	credentialPath := writeTestCredentials(t)
	usagesPath := filepath.Join(t.TempDir(), "usages.json")
	corrupt := []byte("{not json")
	err := os.WriteFile(usagesPath, corrupt, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{
		ctx:            ctx,
		logger:         logger,
		credentialPath: credentialPath,
		httpClient:     &http.Client{},
		userManager:    &UserManager{},
		usageTracker:   &AggregatedUsage{ctx: ctx, filePath: usagesPath, logger: logger},
		listener:       listener.New(listener.Options{Context: ctx, Logger: logger, Network: []string{N.NetworkTCP}}),
	}
	err = service.Start(adapter.StartStateStart)
	if err != nil {
		t.Fatal(err)
	}
	if service.usageTracker != nil {
		t.Fatal("usage tracker retained after load failure")
	}
	err = service.Close()
	if err != nil && !E.IsClosed(err) {
		t.Fatal(err)
	}
	content, err := os.ReadFile(usagesPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, corrupt) {
		t.Fatalf("usage file was overwritten: %q", content)
	}
}

func TestValidationOnlyClosePreservesUsageHistory(t *testing.T) {
	logger := log.NewNOPFactory().Logger()
	ctx, cancel := context.WithCancel(service.ContextWith[adapter.DNSTransportManager](t.Context(), usageTestDNSTransportManager{}))
	defer cancel()
	usagesPath, original := writeUsageHistory(t)
	svc, err := NewService(ctx, logger, "ccm-validation", option.CCMServiceOptions{UsagesPath: usagesPath})
	if err != nil {
		t.Fatal(err)
	}
	if svc.(*Service).usageTracker == nil {
		t.Fatal("usage tracker was not configured")
	}
	// Validation-only boxes construct services and close them without Start.
	err = svc.Close()
	if err != nil && !E.IsClosed(err) {
		t.Fatal(err)
	}
	assertUsageHistoryPreserved(t, usagesPath, original)
}

func TestCredentialsFailureClosePreservesUsageHistory(t *testing.T) {
	logger := log.NewNOPFactory().Logger()
	ctx, cancel := context.WithCancel(service.ContextWith[adapter.DNSTransportManager](t.Context(), usageTestDNSTransportManager{}))
	defer cancel()
	usagesPath, original := writeUsageHistory(t)
	svc, err := NewService(ctx, logger, "ccm-credentials", option.CCMServiceOptions{
		CredentialPath: filepath.Join(t.TempDir(), "missing-credentials.json"),
		UsagesPath:     usagesPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = svc.Start(adapter.StartStateStart)
	if err == nil {
		t.Fatal("expected credentials failure")
	}
	err = svc.Close()
	if err != nil && !E.IsClosed(err) {
		t.Fatal(err)
	}
	assertUsageHistoryPreserved(t, usagesPath, original)
}

func TestCloseAfterSuccessfulStartSavesUsageHistory(t *testing.T) {
	logger := log.NewNOPFactory().Logger()
	ctx, cancel := context.WithCancel(service.ContextWith[adapter.DNSTransportManager](t.Context(), usageTestDNSTransportManager{}))
	defer cancel()
	usagesPath, original := writeUsageHistory(t)
	svc, err := NewService(ctx, logger, "ccm-start", option.CCMServiceOptions{
		CredentialPath: writeTestCredentials(t),
		UsagesPath:     usagesPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = svc.Start(adapter.StartStateStart)
	if err != nil {
		t.Fatal(err)
	}
	err = svc.Close()
	if err != nil && !E.IsClosed(err) {
		t.Fatal(err)
	}
	content, err := os.ReadFile(usagesPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(content, original) {
		t.Fatal("usage history was not saved on close after a successful start")
	}
	var saved struct {
		Combinations []CostCombination `json:"combinations"`
	}
	err = json.Unmarshal(content, &saved)
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.Combinations) != 1 || saved.Combinations[0].Model != "claude-sonnet-4-5" || saved.Combinations[0].Total.RequestCount != 3 {
		t.Fatalf("saved usage history is incomplete: %+v", saved.Combinations)
	}
}
