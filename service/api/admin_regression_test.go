package api

import (
	"context"
	"crypto/ecdh"
	"encoding/base64"
	stdjson "encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Miku0139oao/sidera-core/adapter"
	"github.com/Miku0139oao/sidera-core/common/trafficcontrol"
	C "github.com/Miku0139oao/sidera-core/constant"
	"github.com/Miku0139oao/sidera-core/log"

	"github.com/gofrs/uuid/v5"
	"github.com/stretchr/testify/require"
)

type adminTestOutboundManager struct {
	adapter.OutboundManager
}

func (adminTestOutboundManager) Outbound(string) (adapter.Outbound, bool) { return nil, false }

type adminTestOutbound struct {
	adapter.Outbound
}

func (adminTestOutbound) Tag() string { return "direct" }

func attachAdminTestTraffic(a *adminAPI) {
	a.trafficBaselines = make(map[uuid.UUID]adminTrafficBaseline)
	a.traffic = trafficcontrol.NewManager(adminTestOutboundManager{})
	a.traffic.AddOpenHook(a.recordTrafficOpen)
	a.traffic.AddCloseHook(a.recordTraffic)
}

func openAdminTestConnection(t *testing.T, a *adminAPI, tag string, user string) *trafficcontrol.TrackerMetadata {
	t.Helper()
	client, server := net.Pipe()
	conn := a.traffic.RoutedConnection(context.Background(), server, adapter.InboundContext{Inbound: tag, User: user}, nil, adminTestOutbound{})
	t.Cleanup(func() {
		client.Close()
		conn.Close()
	})
	return conn.(trafficcontrol.Tracker).Metadata()
}

func addAdminTestInbound(a *adminAPI, managed *adminTestManagedService) {
	a.inbounds = append(a.inbounds, adminInboundRuntime{
		Tag: managed.Tag(), Type: managed.Type(), Kind: adminServerKindInbound,
		Manager: &adminManagedRuntime{service: managed},
	})
	for index := range a.inbounds {
		a.runtimes[a.inbounds[index].Tag] = &a.inbounds[index]
	}
}

func adminTestInboundStore(managed *adminTestManagedService, userIDs ...string) *adminInboundStore {
	record := &adminInboundStore{Type: managed.Type(), Authoritative: true, Revision: 1, BlockPassword: "blocked"}
	for _, id := range userIDs {
		record.Users = append(record.Users, &adminUser{
			ID: id + "-id", Inbound: managed.Tag(), Type: managed.Type(),
			Name: id, Password: id + "-password", Enabled: true,
		})
	}
	return record
}

func TestStoreLoadErrorsAreNotHiddenByBackup(t *testing.T) {
	for name, writePrimary := range map[string]func(path string) error{
		"newer version": func(path string) error {
			return os.WriteFile(path, []byte(`{"version":1000}`), 0o600)
		},
		"unreadable": func(path string) error { return os.Mkdir(path, 0o700) },
	} {
		t.Run(name, func(t *testing.T) {
			a := &adminAPI{ctx: context.Background(), logger: log.NewNOPFactory().Logger(), dataPath: filepath.Join(t.TempDir(), "dashboard.json")}
			require.NoError(t, writePrimary(a.dataPath))
			require.NoError(t, os.WriteFile(a.dataPath+".bak", []byte(`{"version":6}`), 0o600))
			require.Error(t, a.loadStore())
		})
	}
}

func TestSaveAfterRecoveryKeepsBackup(t *testing.T) {
	a := newAdminTestAPI(t, &adminTestManagedService{tag: "owned", type_: C.TypeSOCKS}, true)
	a.logger = log.NewNOPFactory().Logger()
	require.NoError(t, a.saveStore())
	backup, err := os.ReadFile(a.dataPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(a.dataPath+".bak", backup, 0o600))
	require.NoError(t, os.WriteFile(a.dataPath, []byte("{corrupt"), 0o600))

	require.NoError(t, a.loadStore())
	require.NoError(t, a.saveStore())
	content, err := os.ReadFile(a.dataPath + ".bak")
	require.NoError(t, err)
	require.Equal(t, backup, content)
	content, err = os.ReadFile(a.dataPath)
	require.NoError(t, err)
	require.True(t, stdjson.Valid(content))

	// The primary file is intact again, so it is rotated as usual.
	require.NoError(t, a.saveStore())
	rotated, err := os.ReadFile(a.dataPath + ".bak")
	require.NoError(t, err)
	require.Equal(t, content, rotated)
}

func TestUserRenameKeepsSubscriptionURLs(t *testing.T) {
	token := base64.RawURLEncoding.EncodeToString(bytesOf(1, 32))
	managed := &adminTestManagedService{tag: "owned", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, managed, false)
	a.store.Inbounds[managed.tag] = adminTestInboundStore(managed, "alice")
	a.store.Subscriptions["alice"] = token
	a.store.ExternalSubscriptions["alice"] = "legacy"
	a.router = a.buildRouter()
	rename := func(name string) int {
		body, err := stdjson.Marshal(map[string]any{
			"inbound": managed.tag, "name": name, "password": "alice-password", "enabled": true,
			"revision": a.store.Inbounds[managed.tag].Revision,
		})
		require.NoError(t, err)
		return adminRequest(a, http.MethodPut, adminRoutePrefix+"/users/alice-id", body).Code
	}
	require.Equal(t, http.StatusOK, rename("bob"))
	require.Equal(t, map[string]string{"bob": token}, a.store.Subscriptions)
	require.Equal(t, map[string]string{"bob": "legacy"}, a.store.ExternalSubscriptions)

	managed.updateErr = os.ErrInvalid
	require.Equal(t, http.StatusInternalServerError, rename("carol"))
	require.Equal(t, map[string]string{"bob": token}, a.store.Subscriptions)
	require.Equal(t, map[string]string{"bob": "legacy"}, a.store.ExternalSubscriptions)
}

func TestServerTagsAreNormalizedAndUnescaped(t *testing.T) {
	a := newAdminTestAPI(t, &adminTestManagedService{tag: "owned", type_: C.TypeSOCKS}, false)
	a.ctx = adminTestContext()
	a.router = a.buildRouter()
	create := func(tag string) int {
		config, err := stdjson.Marshal(map[string]any{"type": "socks", "tag": tag, "listen_port": 1080})
		require.NoError(t, err)
		body, err := stdjson.Marshal(adminServerInput{Kind: adminServerKindInbound, Config: config})
		require.NoError(t, err)
		return adminRequest(a, http.MethodPost, adminRoutePrefix+"/servers", body).Code
	}
	const tag = "node@1:a b%"
	require.Equal(t, http.StatusCreated, create(" "+tag+" "))
	require.Contains(t, a.store.Servers, tag)
	var header struct {
		Tag string `json:"tag"`
	}
	require.NoError(t, stdjson.Unmarshal(a.store.Servers[tag].Config, &header))
	require.Equal(t, tag, header.Tag)
	require.Equal(t, http.StatusBadRequest, create("tab\tinside"))

	// encodeURIComponent escapes more than the Go URL parser does.
	for _, escaped := range []string{"node%401%3Aa%20b%25", url.PathEscape(tag)} {
		response := adminRequest(a, http.MethodGet, adminRoutePrefix+"/servers/"+escaped, nil)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	}
}

func TestReconcileContinuesAfterInboundFailure(t *testing.T) {
	broken := &adminTestManagedService{tag: "broken", type_: C.TypeSOCKS, updateErr: os.ErrInvalid}
	working := &adminTestManagedService{tag: "working", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, broken, false)
	addAdminTestInbound(a, working)
	a.store.Inbounds[broken.tag] = adminTestInboundStore(broken, "alice")
	a.store.Inbounds[working.tag] = adminTestInboundStore(working, "alice", "bob")
	attachAdminTestTraffic(a)
	alice := openAdminTestConnection(t, a, broken.tag, "alice")
	bob := openAdminTestConnection(t, a, working.tag, "bob")
	a.store.Inbounds[broken.tag].Users[0].Enabled = false

	require.ErrorIs(t, a.reconcile(), os.ErrInvalid)
	require.Len(t, working.users, 2)
	require.Nil(t, a.traffic.Connection(alice.ID))
	require.NotNil(t, a.traffic.Connection(bob.ID))
}

func TestTrafficOfRenamedUserIsSettledByIdentity(t *testing.T) {
	managed := &adminTestManagedService{tag: "owned", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, managed, true)
	a.store.Inbounds[managed.tag] = adminTestInboundStore(managed, "alice", "bob")
	attachAdminTestTraffic(a)
	connection := openAdminTestConnection(t, a, managed.tag, "alice")
	connection.Upload.Store(10)
	connection.Download.Store(20)
	alice, bob := a.store.Inbounds[managed.tag].Users[0], a.store.Inbounds[managed.tag].Users[1]
	// The connection keeps the old name, which now belongs to another user.
	alice.Name, bob.Name = "carol", "alice"

	a.trafficAccess.Lock()
	a.baselineUserTrafficLocked(managed.tag, "alice", true)
	a.trafficAccess.Unlock()
	require.Zero(t, bob.UploadBytes)
	require.Zero(t, alice.UploadBytes)

	a.trafficAccess.Lock()
	a.baselineUserTrafficLocked(managed.tag, "carol", true)
	a.trafficAccess.Unlock()
	require.EqualValues(t, 10, alice.UploadBytes)
	require.EqualValues(t, 20, alice.DownloadBytes)
	require.Zero(t, a.activeUsage()[adminUserKey(managed.tag, "carol")].Upload)
}

func TestActiveUsageSkipsClosedConnections(t *testing.T) {
	managed := &adminTestManagedService{tag: "owned", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, managed, true)
	a.store.Inbounds[managed.tag] = adminTestInboundStore(managed, "alice")
	attachAdminTestTraffic(a)
	connection := openAdminTestConnection(t, a, managed.tag, "alice")
	a.trafficAccess.Lock()
	_, tracked := a.activeTrafficBaselineLocked(connection.ID)
	a.trafficAccess.Unlock()
	require.True(t, tracked)
	require.NoError(t, a.traffic.Connection(connection.ID).Close())
	a.trafficAccess.Lock()
	_, tracked = a.activeTrafficBaselineLocked(connection.ID)
	a.trafficAccess.Unlock()
	require.False(t, tracked)
}

func TestDeleteServerRestoresUsersIfSaveFails(t *testing.T) {
	managed := &adminTestManagedService{tag: "pending", type_: C.TypeSOCKS}
	a := newAdminTestAPI(t, &adminTestManagedService{tag: "owned", type_: C.TypeSOCKS}, false)
	a.store.Servers["pending"] = &adminServerStore{Kind: adminServerKindInbound, Type: C.TypeSOCKS, Revision: 1}
	a.store.Inbounds["pending"] = adminTestInboundStore(managed, "alice")
	blockedParent := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(blockedParent, nil, 0o600))
	a.dataPath = filepath.Join(blockedParent, "dashboard.json")
	a.router = a.buildRouter()

	response := adminRequest(a, http.MethodDelete, adminRoutePrefix+"/servers/pending?revision=1", nil)
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.Contains(t, a.store.Servers, "pending")
	require.Len(t, a.store.Inbounds["pending"].Users, 1)
}

func TestShadowsocksMethodChangeRequiresUsablePasswords(t *testing.T) {
	shortKey := base64.StdEncoding.EncodeToString(bytesOf(1, 16))
	record := &adminInboundStore{BlockPassword: shortKey, Users: []*adminUser{{Name: "alice", Password: shortKey}}}
	method := func(name string) stdjson.RawMessage { return stdjson.RawMessage(`{"method":"` + name + `"}`) }
	require.NoError(t, prepareShadowsocksMethodChange(record, method("2022-blake3-aes-128-gcm")))
	require.Equal(t, shortKey, record.BlockPassword)
	require.ErrorContains(t, prepareShadowsocksMethodChange(record, method("2022-blake3-aes-256-gcm")), "alice")

	record.Users = nil
	require.NoError(t, prepareShadowsocksMethodChange(record, method("2022-blake3-aes-256-gcm")))
	key, err := base64.StdEncoding.DecodeString(record.BlockPassword)
	require.NoError(t, err)
	require.Len(t, key, 32)
}

func TestRealitySubscriptionFallsBackToConfiguredServerName(t *testing.T) {
	privateKey, err := ecdh.X25519().NewPrivateKey(bytesOf(1, 32))
	require.NoError(t, err)
	profile := subscriptionTestProfile(C.TypeVLESS, `{"tls":{"enabled":true,"server_name":"www.example.com","reality":{"enabled":true,"private_key":"`+base64.RawURLEncoding.EncodeToString(privateKey.Bytes())+`"}}}`, "vless.example.com", 443)
	user := &adminUser{Name: "alice", UUID: "11111111-1111-1111-1111-111111111111", Enabled: true}
	for advertised, expected := range map[string]string{"": "www.example.com", "advertised.example.com": "advertised.example.com"} {
		profile.Advertise.TLSServerName = advertised
		link, ok := subscriptionLink(context.Background(), "reality", profile, user)
		require.True(t, ok)
		parsed, err := url.Parse(link)
		require.NoError(t, err)
		require.Equal(t, expected, parsed.Query().Get("sni"))
	}
}

func TestConnectionTrackerClosesHijackedConnections(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	tracker := newConnectionTracker(listener)
	hijacked := make(chan net.Conn, 1)
	server := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			conn, _, hijackErr := http.NewResponseController(writer).Hijack()
			if hijackErr == nil {
				hijacked <- conn
			}
		}),
	}
	go server.Serve(tracker)
	client, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer client.Close()
	_, err = client.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"))
	require.NoError(t, err)
	select {
	case <-hijacked:
	case <-time.After(10 * time.Second):
		t.Fatal("request was not handled")
	}
	require.NoError(t, server.Close())
	tracker.closeConnections()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(10*time.Second)))
	_, err = client.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.Empty(t, tracker.connections)
}
