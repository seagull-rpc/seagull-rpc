package dev

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
)

func TestInventoryRoutesAreReadOnlyAndReturnArrays(t *testing.T) {
	i := inspect.New()
	i.SessionStart(inspect.Session{ID: "opaque-session", Side: "server", Transport: "ws"})
	i.Identity("opaque-session", "opaque-user", "reader")
	i.NodeSource(func() []inspect.Node {
		return []inspect.Node{{ID: "node-1", SessionID: "opaque-session", Services: []string{"Chat"}}}
	})
	i.SetKeys("client", []inspect.Key{{Generation: 0, Fingerprint: strings.Repeat("a", 64)}})
	for _, tc := range []struct{ path, want string }{
		{"/api/sessions", inspect.SessionRef("opaque-session")},
		{"/api/nodes", "node-1"},
		{"/api/keys", strings.Repeat("a", 64)},
	} {
		t.Run(tc.path, func(t *testing.T) {
			rt := &Runtime{inventory: i}
			mux := http.NewServeMux()
			rt.inventoryRoutes(mux)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
				t.Fatalf("status=%d headers=%v", rec.Code, rec.Header())
			}
			var rows []map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &rows); err != nil || len(rows) != 1 || !strings.Contains(rec.Body.String(), tc.want) {
				t.Fatalf("body=%s err=%v", rec.Body.String(), err)
			}
			if strings.Contains(rec.Body.String(), "opaque-session") {
				t.Fatal("raw session ID exposed")
			}
			if tc.path == "/api/nodes" && rows[0]["SessionID"] != inspect.SessionRef("opaque-session") {
				t.Fatalf("node session reference: %v", rows[0]["SessionID"])
			}
			for _, bad := range []string{"Password", "Token", "Credentials", "RemoteAddr", "IP"} {
				if strings.Contains(rec.Body.String(), bad) {
					t.Fatalf("unexpected sensitive field %s", bad)
				}
			}
			denied := httptest.NewRecorder()
			mux.ServeHTTP(denied, httptest.NewRequest(http.MethodPost, tc.path, nil))
			if denied.Code != http.StatusMethodNotAllowed {
				t.Fatalf("POST status=%d", denied.Code)
			}
		})
	}
}

func TestEmptyInventoryRoutesReturnEmptyArrays(t *testing.T) {
	mux := http.NewServeMux()
	(&Runtime{}).inventoryRoutes(mux)
	for _, path := range []string{"/api/sessions", "/api/nodes", "/api/keys"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "[]" {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
	}
}
