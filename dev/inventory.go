package dev

import (
	"net/http"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
)

// inventoryRoutes exposes only local, read-only inventory snapshots.
func (rt *Runtime) inventoryRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/sessions", func(w http.ResponseWriter, _ *http.Request) {
		sessions := []inspect.Session{}
		if rt.inventory != nil {
			sessions = rt.inventory.Sessions()
			for n := range sessions {
				sessions[n].ID = inspect.SessionRef(sessions[n].ID)
			}
		}
		sendJSON(w, sessions)
	})
	mux.HandleFunc("GET /api/nodes", func(w http.ResponseWriter, _ *http.Request) {
		nodes := []inspect.Node{}
		if rt.inventory != nil {
			nodes = rt.inventory.Nodes()
			for n := range nodes {
				nodes[n].SessionID = inspect.SessionRef(nodes[n].SessionID)
			}
		}
		sendJSON(w, nodes)
	})
	mux.HandleFunc("GET /api/keys", func(w http.ResponseWriter, _ *http.Request) {
		keys := []inspect.Key{}
		if rt.inventory != nil {
			keys = rt.inventory.Keys()
		}
		sendJSON(w, keys)
	})
}
