package daemon

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The service can stop between the started event and the use of the instance.
func TestRequestsWithoutInstanceFail(t *testing.T) {
	startedService := NewStartedService(ServiceOptions{Context: t.Context()})
	defer startedService.Close()
	startedService.serviceStatus = &ServiceStatus{Status: ServiceStatus_STARTED}
	_, err := startedService.TailscaleLogout(t.Context(), &TailscaleLogoutRequest{})
	require.ErrorIs(t, err, os.ErrInvalid)
}

type sshTestServer struct {
	grpc.BidiStreamingServer[TailscaleSSHClientMessage, TailscaleSSHServerMessage]
	ctx context.Context
}

func (s *sshTestServer) Context() context.Context    { return s.ctx }
func (s *sshTestServer) SetHeader(metadata.MD) error { return nil }
func (s *sshTestServer) Recv() (*TailscaleSSHClientMessage, error) {
	return &TailscaleSSHClientMessage{}, nil
}
func (s *sshTestServer) Send(*TailscaleSSHServerMessage) error { return nil }

func TestTailscaleSSHRequiresStart(t *testing.T) {
	startedService := NewStartedService(ServiceOptions{Context: t.Context()})
	defer startedService.Close()
	startedService.serviceStatus = &ServiceStatus{Status: ServiceStatus_STARTED}
	startedService.instance = &Instance{}
	err := startedService.StartTailscaleSSHSession(&sshTestServer{ctx: t.Context()})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
