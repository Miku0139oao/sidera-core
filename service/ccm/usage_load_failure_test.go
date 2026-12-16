package ccm

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/log"
	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
)

func TestStartDisablesUsageTrackingOnLoadFailure(t *testing.T) {
	logger := log.NewNOPFactory().Logger()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	err := os.WriteFile(credentialPath, []byte(`{"claudeAiOauth":{"accessToken":"a","refreshToken":"b","expiresAt":9999999999999}}`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	usagesPath := filepath.Join(t.TempDir(), "usages.json")
	corrupt := []byte("{not json")
	err = os.WriteFile(usagesPath, corrupt, 0o600)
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
