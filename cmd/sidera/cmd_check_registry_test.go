package main

import (
	"context"
	"io"
	"testing"

	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"
	"github.com/sagernet/sing/service"
)

func TestValidateConfigOptionsDoesNotShareRegistry(t *testing.T) {
	setRuntimeTestContext(t)
	sentinel := log.NewDefaultFactory(context.Background(), log.Formatter{}, io.Discard, "", nil, true)
	globalCtx = service.ContextWith[log.Factory](globalCtx, sentinel)
	err := validateConfigOptions(option.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := service.FromContext[log.Factory](globalCtx); got != sentinel {
		t.Fatal("validation replaced the service registry entry in the shared context")
	}
}
