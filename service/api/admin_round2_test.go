package api

import (
	stdjson "encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	C "github.com/Miku0139oao/sidera-core/constant"

	"github.com/stretchr/testify/require"
)

func TestDeleteUserGroupConflictKeepsAllMemberships(t *testing.T) {
	first := &adminTestManagedService{tag: "first", type_: C.TypeSOCKS}
	second := &adminTestManagedService{tag: "second", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, first, false)
	addAdminTestInbound(a, second)
	a.store.Accounts = map[string]*adminAccount{"account": {ID: "account", Name: "Alice", PolicyScope: adminAccountPolicyGlobal, Enabled: true, Revision: 1, CreatedAt: 1, UpdatedAt: 1}}
	for index, managed := range []*adminTestManagedService{first, second} {
		a.store.Inbounds[managed.Tag()] = &adminInboundStore{Type: managed.Type(), Authoritative: true, Revision: 1, Users: []*adminUser{{
			ID: strconv.Itoa(index), AccountID: "account", Inbound: managed.Tag(), Type: managed.Type(), Name: "Alice", Password: "password", Enabled: true,
		}}}
	}
	a.router = a.buildRouter()
	body, err := stdjson.Marshal(map[string]any{"account_revision": 1, "revisions": map[string]int64{"first": 1, "second": 99}})
	require.NoError(t, err)
	response := adminRequest(a, http.MethodDelete, adminRoutePrefix+"/user-groups/Alice", body)
	require.Equal(t, http.StatusConflict, response.Code, response.Body.String())
	require.Len(t, a.store.Inbounds["first"].Users, 1, "a rejected request deleted a membership")
	require.Len(t, a.store.Inbounds["second"].Users, 1)
}

func TestRenewalIgnoresInboundWithoutRuntime(t *testing.T) {
	now := time.Now().UnixMilli()
	managed := &adminTestManagedService{tag: "live", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, managed, false)
	a.store.Accounts = map[string]*adminAccount{"account": {
		ID: "account", Name: "Alice", PolicyScope: adminAccountPolicyGlobal, Enabled: true, QuotaBytes: 1000,
		ExpiresAt: now - adminDayMilliseconds, ResetDays: 30, Revision: 1, CreatedAt: 1, UpdatedAt: 1,
	}}
	for _, tag := range []string{"live", "removed"} {
		a.store.Inbounds[tag] = &adminInboundStore{Type: managed.Type(), Authoritative: true, Revision: 1, Users: []*adminUser{{
			ID: tag, AccountID: "account", Inbound: tag, Type: managed.Type(), Name: "Alice", Password: "password", Enabled: true, UploadBytes: 10,
		}}}
	}
	require.NoError(t, a.renewExpiredAccounts(now))
	require.Greater(t, a.store.Accounts["account"].ExpiresAt, now)
	require.Zero(t, a.store.Inbounds["live"].Users[0].UploadBytes)
	require.Zero(t, a.store.Inbounds["removed"].Users[0].UploadBytes)
}

type hookedManagedService struct {
	*adminTestManagedService
	hook func()
}

func (s *hookedManagedService) UpdateManagedUsers(users []adapter.ManagedUser) error {
	s.hook()
	return s.adminTestManagedService.UpdateManagedUsers(users)
}

func TestReconcileClosesConnectionsWithFullTrafficQueue(t *testing.T) {
	managed := &adminTestManagedService{tag: "in", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, managed, false)
	attachAdminTestTraffic(a)
	a.store.Inbounds["in"] = adminTestInboundStore(managed, "alice")
	metadata := openAdminTestConnection(t, a, "in", "alice")
	metadata.Upload.Store(5)
	a.store.Inbounds["in"].Users[0].Enabled = false
	updated := false
	// Other connections fill the queue while the users are being updated.
	a.inbounds[0].Manager.service = &hookedManagedService{managed, func() {
		updated = true
		for index := range adminPendingTrafficLimit {
			a.queuePendingTraffic(adminTrafficEvent{Inbound: "other", UserID: strconv.Itoa(index), Upload: 1})
		}
	}}
	done := make(chan error, 1)
	go func() { done <- a.reconcile() }()
	select {
	case err := <-done:
		require.NoError(t, err)
		require.True(t, updated)
		require.Zero(t, a.traffic.ConnectionsLen())
		require.EqualValues(t, 5, a.store.Inbounds["in"].Users[0].UploadBytes)
	case <-time.After(5 * time.Second):
		t.Fatal("reconcile waits for itself")
	}
}
