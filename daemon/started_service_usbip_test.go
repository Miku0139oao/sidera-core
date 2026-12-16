//go:build with_usbip && (linux || (darwin && cgo) || windows)

package daemon

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/sagernet/sing-usbip"

	"google.golang.org/grpc/metadata"
)

type usbipTestProvider struct {
	removedBusID string
}

func (p *usbipTestProvider) AddDevice(usbip.ProvidedDeviceInfo, usbip.DeviceTransport) (string, error) {
	return "1-1", nil
}

func (p *usbipTestProvider) RemoveDevice(busID string) {
	p.removedBusID = busID
}

func (p *usbipTestProvider) SubscribeDevices(context.Context, func([]usbip.ControlDeviceInfo)) {}

var _ adapter.USBIPDynamicServer = (*usbipTestProvider)(nil)

type usbipTestStream struct {
	ctx  context.Context
	sent chan *USBServerMessage
}

func (s *usbipTestStream) Send(message *USBServerMessage) error {
	s.sent <- message
	return nil
}

func (s *usbipTestStream) Recv() (*USBProviderMessage, error) { return nil, io.EOF }
func (s *usbipTestStream) SetHeader(metadata.MD) error        { return nil }
func (s *usbipTestStream) SendHeader(metadata.MD) error       { return nil }
func (s *usbipTestStream) SetTrailer(metadata.MD)             {}
func (s *usbipTestStream) Context() context.Context           { return s.ctx }
func (s *usbipTestStream) SendMsg(any) error                  { return nil }
func (s *usbipTestStream) RecvMsg(any) error                  { return nil }

func newTestProvidedDevice(stream *usbProviderStream, provider adapter.USBIPDynamicServer, deviceID string) *usbProvidedDevice {
	deviceCtx, deviceCancel := context.WithCancel(context.Background())
	return &usbProvidedDevice{
		deviceID: deviceID,
		busID:    "1-1",
		provider: provider,
		stream:   stream,
		ctx:      deviceCtx,
		cancel:   deviceCancel,
		pending:  make(map[uint64]chan *USBURBResponse),
	}
}

func TestUSBProvidedDeviceCloseCancelsPendingSubmit(t *testing.T) {
	fakeStream := &usbipTestStream{ctx: t.Context(), sent: make(chan *USBServerMessage, 8)}
	stream := &usbProviderStream{server: fakeStream}
	provider := &usbipTestProvider{}
	device := newTestProvidedDevice(stream, provider, "dev-1")
	defer device.cancel()

	result := make(chan usbip.URBResponse, 1)
	go func() {
		result <- device.Submit(usbip.URBRequest{Endpoint: 0x81})
	}()
	select {
	case message := <-fakeStream.sent:
		if message.GetUrbRequest() == nil {
			t.Fatalf("unexpected message: %v", message)
		}
	case <-time.After(time.Second):
		t.Fatal("URB request was not sent")
	}

	device.close()
	select {
	case response := <-result:
		if response.Error == nil || !strings.Contains(response.Error.Error(), "context canceled") {
			t.Fatalf("unexpected submit result: %v", response.Error)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Submit did not return after device detach")
	}
	if provider.removedBusID != "1-1" {
		t.Fatalf("removed bus ID=%q", provider.removedBusID)
	}
	lateResult := device.Submit(usbip.URBRequest{Endpoint: 0x81})
	if lateResult.Error == nil || !strings.Contains(lateResult.Error.Error(), "device detached") {
		t.Fatalf("unexpected submit after close: %v", lateResult.Error)
	}
}

func TestUSBProviderStreamSequenceAcrossDeviceReuse(t *testing.T) {
	fakeStream := &usbipTestStream{ctx: t.Context(), sent: make(chan *USBServerMessage, 8)}
	stream := &usbProviderStream{server: fakeStream}
	provider := &usbipTestProvider{}

	submitAndRespond := func(device *usbProvidedDevice) uint64 {
		t.Helper()
		result := make(chan usbip.URBResponse, 1)
		go func() {
			result <- device.Submit(usbip.URBRequest{Endpoint: 0x81})
		}()
		select {
		case message := <-fakeStream.sent:
			request := message.GetUrbRequest()
			if request == nil {
				t.Fatalf("unexpected message: %v", message)
			}
			device.deliver(&USBURBResponse{Seq: request.GetSeq()})
			select {
			case response := <-result:
				if response.Error != nil {
					t.Fatal(response.Error)
				}
			case <-time.After(time.Second):
				t.Fatal("Submit did not receive response")
			}
			return request.GetSeq()
		case <-time.After(time.Second):
			t.Fatal("URB request was not sent")
			return 0
		}
	}

	firstDevice := newTestProvidedDevice(stream, provider, "dev-1")
	firstSeq := submitAndRespond(firstDevice)
	firstDevice.close()

	secondDevice := newTestProvidedDevice(stream, provider, "dev-1")
	defer secondDevice.cancel()
	secondSeq := submitAndRespond(secondDevice)
	if secondSeq <= firstSeq {
		t.Fatalf("sequence did not increase across reused device ID: first=%d second=%d", firstSeq, secondSeq)
	}
}
