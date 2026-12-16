package ssmapi

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/listener"
	"github.com/Miku0139oao/sidera-core/log"
	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
)

func newTestSSMAPIService(ctx context.Context, cancel context.CancelFunc, logger log.ContextLogger, cachePath string) *Service {
	return &Service{
		ctx:        ctx,
		cancel:     cancel,
		logger:     logger,
		listener:   listener.New(listener.Options{Context: ctx, Logger: logger, Network: []string{N.NetworkTCP}}),
		httpServer: &http.Server{},
		cachePath:  cachePath,
	}
}

func TestStartDisablesCacheSavingOnLoadFailure(t *testing.T) {
	t.Run("corrupt-cache-removed-not-recreated", func(t *testing.T) {
		var output bytes.Buffer
		factory := log.NewDefaultFactory(context.Background(), log.Formatter{}, &output, "", nil, false)
		logger := factory.Logger()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cachePath := filepath.Join(t.TempDir(), "cache.json")
		err := os.WriteFile(cachePath, []byte("{not json"), 0o600)
		if err != nil {
			t.Fatal(err)
		}
		service := newTestSSMAPIService(ctx, cancel, logger, cachePath)
		err = service.Start(adapter.StartStateStart)
		if err != nil {
			t.Fatal(err)
		}
		if service.saveTicker != nil {
			t.Fatal("save ticker started after cache load failure")
		}
		if _, statErr := os.Stat(cachePath); statErr == nil {
			t.Fatal("corrupt cache file was not removed by load")
		}
		if !strings.Contains(output.String(), "saving disabled") {
			t.Fatalf("load failure was not logged: %q", output.String())
		}
		err = service.Close()
		if err != nil && !E.IsClosed(err) {
			t.Fatal(err)
		}
		if _, statErr := os.Stat(cachePath); statErr == nil {
			t.Fatal("cache file was recreated after cache load failure")
		}
	})
	t.Run("unreadable-cache-not-saved", func(t *testing.T) {
		var output bytes.Buffer
		factory := log.NewDefaultFactory(context.Background(), log.Formatter{}, &output, "", nil, false)
		logger := factory.Logger()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cachePath := t.TempDir()
		service := newTestSSMAPIService(ctx, cancel, logger, cachePath)
		err := service.Start(adapter.StartStateStart)
		if err != nil {
			t.Fatal(err)
		}
		if service.saveTicker != nil {
			t.Fatal("save ticker started after cache load failure")
		}
		err = service.Close()
		if err != nil && !E.IsClosed(err) {
			t.Fatal(err)
		}
		if info, statErr := os.Stat(cachePath); statErr != nil || !info.IsDir() {
			t.Fatal("cache path was replaced")
		}
		if !strings.Contains(output.String(), "saving disabled") {
			t.Fatalf("load failure was not logged: %q", output.String())
		}
		if strings.Contains(output.String(), "save cache") {
			t.Fatalf("cache save was attempted after load failure: %q", output.String())
		}
	})
}
