package v2raygrpc

import (
	"errors"
	"net"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/option"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"google.golang.org/grpc"
)

func TestClientIsUsableAfterReset(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	transport, err := NewClient(t.Context(), N.SystemDialer, M.SocksaddrFromNet(listener.Addr()), option.V2RayGRPCOptions{ServiceName: "test"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := transport.(*Client)
	first, err := client.connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	adapter.ResetV2RayClientTransport(transport)
	second, err := client.connect(t.Context())
	if err != nil {
		t.Fatal("connect after reset: ", err)
	}
	if first == second {
		t.Fatal("reset kept the old connection")
	}
	if err = transport.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = client.connect(t.Context()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("connect after Close = %v, want net.ErrClosed", err)
	}
}

func TestResetRetriesPendingAttempt(t *testing.T) {
	// A listener that never answers keeps the first attempt pending.
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	transport, err := NewClient(t.Context(), N.SystemDialer, M.SocksaddrFromNet(silent.Addr()), option.V2RayGRPCOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := transport.(*Client)
	result := make(chan error, 1)
	go func() {
		_, connectErr := client.connect(t.Context())
		result <- connectErr
	}()
	accepted, err := silent.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Close()
	client.Reset()
	accepted, err = silent.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Close()
	_ = client.Close()
	if err = <-result; err == nil {
		t.Fatal("connect succeeded without a server")
	}
}
