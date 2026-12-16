package daemon

import (
	"context"
	"io"
	"testing"

	box "github.com/Miku0139oao/sidera-core"
	adapterCert "github.com/Miku0139oao/sidera-core/adapter/certificate"
	adapterEndpoint "github.com/Miku0139oao/sidera-core/adapter/endpoint"
	adapterInbound "github.com/Miku0139oao/sidera-core/adapter/inbound"
	adapterOutbound "github.com/Miku0139oao/sidera-core/adapter/outbound"
	boxService "github.com/Miku0139oao/sidera-core/adapter/service"
	"github.com/Miku0139oao/sidera-core/dns"
	coreLog "github.com/Miku0139oao/sidera-core/log"
	"github.com/sagernet/sing/service"
)

func TestCheckConfigDoesNotShareRegistry(t *testing.T) {
	serviceContext := box.Context(
		context.Background(),
		adapterInbound.NewRegistry(),
		adapterOutbound.NewRegistry(),
		adapterEndpoint.NewRegistry(),
		dns.NewTransportRegistry(),
		boxService.NewRegistry(),
		adapterCert.NewRegistry(),
	)
	sentinel := coreLog.NewDefaultFactory(context.Background(), coreLog.Formatter{}, io.Discard, "", nil, true)
	serviceContext = service.ContextWith[coreLog.Factory](serviceContext, sentinel)
	startedService := NewStartedService(ServiceOptions{Context: serviceContext})
	defer startedService.Close()
	err := startedService.CheckConfig(context.Background(), "{}")
	if err != nil {
		t.Fatal(err)
	}
	if got := service.FromContext[coreLog.Factory](serviceContext); got != sentinel {
		t.Fatal("config check replaced the service registry entry in the service context")
	}
}
