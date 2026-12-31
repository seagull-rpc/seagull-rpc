package dev

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
)

func TestClientInventoryProjection(t *testing.T) {
	inv := inspect.New()
	owner := inv.StartOwned(inspect.Session{ID: "opaque-client", Side: "client", Transport: "ws", Role: "guest"}, false)
	owner.Role("editor")
	mux := http.NewServeMux()
	(&Runtime{inventory: inv}).inventoryRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/sessions", nil))
	var rows []inspect.Session
	if err := json.Unmarshal(rec.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != inspect.SessionRef("opaque-client") || rows[0].Side != "client" || rows[0].Role != "editor" || rows[0].UserID != "" {
		t.Fatalf("projection: %+v", rows)
	}
}
