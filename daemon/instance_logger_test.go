package daemon

import (
	"context"
	"testing"

	box "github.com/Miku0139oao/sidera-core"
	adapterCert "github.com/Miku0139oao/sidera-core/adapter/certificate"
	adapterEndpoint "github.com/Miku0139oao/sidera-core/adapter/endpoint"
	adapterInbound "github.com/Miku0139oao/sidera-core/adapter/inbound"
	adapterOutbound "github.com/Miku0139oao/sidera-core/adapter/outbound"
	boxService "github.com/Miku0139oao/sidera-core/adapter/service"
	"github.com/Miku0139oao/sidera-core/dns"
	_ "github.com/Miku0139oao/sidera-core/experimental/clashapi"
	coreLog "github.com/Miku0139oao/sidera-core/log"
)

func TestNewInstanceDoesNotReplaceStdLogger(t *testing.T) {
	serviceContext := box.Context(
		context.Background(),
		adapterInbound.NewRegistry(),
		adapterOutbound.NewRegistry(),
		adapterEndpoint.NewRegistry(),
		dns.NewTransportRegistry(),
		boxService.NewRegistry(),
		adapterCert.NewRegistry(),
	)
	startedService := NewStartedService(ServiceOptions{Context: serviceContext})
	defer startedService.Close()

	before := coreLog.StdLogger()
	instance, err := startedService.newInstance(serviceContext, "{}", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.cancel()
	if after := coreLog.StdLogger(); after != before {
		t.Fatal("starting an instance replaced the process standard logger")
	}
}
