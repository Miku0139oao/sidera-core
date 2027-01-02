package anytls

import (
	"context"
	"testing"

	"github.com/Miku0139oao/sidera-core/adapter"

	"github.com/stretchr/testify/require"
)

func TestSessionUserIsRevokedWithItsPassword(t *testing.T) {
	inbound := &Inbound{users: []adapter.ManagedUser{{Name: "alice", Password: "old"}, {Name: "bob", Password: "same"}}}
	ctx := context.WithValue(t.Context(), sessionUsersKey{}, inbound.users)
	require.True(t, inbound.sessionUserValid(ctx, "alice"))
	inbound.users = []adapter.ManagedUser{{Name: "bob", Password: "same"}, {Name: "alice", Password: "new"}}
	require.False(t, inbound.sessionUserValid(ctx, "alice"))
	require.True(t, inbound.sessionUserValid(ctx, "bob"))
	require.True(t, inbound.sessionUserValid(context.WithValue(t.Context(), sessionUsersKey{}, inbound.users), "alice"))
	inbound.users = nil
	require.False(t, inbound.sessionUserValid(ctx, "bob"))
}
