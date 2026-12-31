package seagull

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestLiveNodeInventoryOnAdminServer(t *testing.T) {
	rt, err := dev.Local(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if err = rt.StartAdmin(0); err != nil {
		t.Fatal(err)
	}
	authority, err := Open(filepath.Join(t.TempDir(), "authority"), nodehost.Profiles{"chat": {"Chat"}})
	if err != nil {
		t.Fatal(err)
	}
	credential := filepath.Join(t.TempDir(), "node.json")
	if err = authority.Issue("chat", "node-1", credential); err != nil {
		t.Fatal(err)
	}
	cred, err := nodehost.Read(credential)
	if err != nil {
		t.Fatal(err)
	}
	gateway := cluster.New("v1", rpc.NewRegistry())
	gateway.Register(service("Chat"), cluster.Access{})
	mux := http.NewServeMux()
	stop, err := authority.Serve(rt.Context(), mux, gateway, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	host := httptest.NewServer(mux)
	defer host.Close()
	cfg, dialer, err := SettingsFor(host.URL, cred, "ws")
	if err != nil {
		t.Fatal(err)
	}
	node, err := cluster.NewWorker("v1", 1, service("Chat")).Connect(t.Context(), cfg, dialer())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	response, err := httpClient.Get(rt.URL() + "/api/nodes")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var rows []inspect.Node
	if err = json.NewDecoder(response.Body).Decode(&rows); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || len(rows) != 1 || rows[0].ID != "node-1" || rows[0].SessionID != inspect.SessionRef(node.Session().ID()) || len(rows[0].Services) != 1 || rows[0].Services[0] != "Chat" {
		t.Fatalf("node inventory: status=%d rows=%+v", response.StatusCode, rows)
	}
	if err = stop(); err != nil {
		t.Fatal(err)
	}
	response, err = httpClient.Get(rt.URL() + "/api/nodes")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if err = json.NewDecoder(response.Body).Decode(&rows); err != nil || len(rows) != 0 {
		t.Fatalf("inventory after close: %v %v", rows, err)
	}
}
