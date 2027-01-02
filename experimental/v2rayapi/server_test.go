package v2rayapi

import (
	"net"
	"testing"

	"github.com/Miku0139oao/sidera-core/log"
	"github.com/Miku0139oao/sidera-core/option"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestServerCloseOwnsGRPCListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	server := &Server{grpcServer: grpcServer, tcpListener: listener}
	go grpcServer.Serve(listener)
	require.NoError(t, server.Close())
}

func TestServerWithoutStatsHasNoTracker(t *testing.T) {
	server, err := NewServer(log.NewNOPFactory().NewLogger(""), option.V2RayAPIOptions{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	// A typed nil pointer would be registered as a tracker.
	require.True(t, server.StatsService() == nil)
}
