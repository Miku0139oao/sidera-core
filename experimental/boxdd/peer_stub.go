//go:build !windows && !linux

package main

import (
	"context"
	"errors"

	"google.golang.org/grpc"
)

var errPeerAuthUnsupported = errors.New("boxdd peer authentication is not supported on this platform")

func platformServerOptions(daemon *Daemon) ([]grpc.ServerOption, error) {
	return nil, errPeerAuthUnsupported
}

func platformFallbackPeerIdentity(ctx context.Context) (peerIdentity, error) {
	return peerIdentity{}, errPeerAuthUnsupported
}
