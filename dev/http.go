package dev

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"
)

//go:embed web/*
var assets embed.FS

func (rt *Runtime) routes() http.Handler {
	mux := http.NewServeMux()
	rt.inventoryRoutes(mux)
	mux.HandleFunc("GET /api/overview", func(w http.ResponseWriter, _ *http.Request) { sendJSON(w, rt.overview()) })
	mux.HandleFunc("GET /api/logs", func(w http.ResponseWriter, _ *http.Request) { sendJSON(w, rt.logs.recent()) })
	mux.HandleFunc("GET /api/metrics", func(w http.ResponseWriter, _ *http.Request) { sendJSON(w, rt.counters.snapshot()) })
	for route, file := range map[string]string{"GET /{$}": "index.html", "GET /app.js": "app.js", "GET /admin.js": "admin.js", "GET /styles.css": "styles.css"} {
		content, err := assets.ReadFile("web/" + file)
		if err != nil {
			panic(err)
		}
		media := map[string]string{"index.html": "text/html", "app.js": "text/javascript", "admin.js": "text/javascript", "styles.css": "text/css"}[file]
		mux.HandleFunc(route, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", media+"; charset=utf-8")
			_, _ = w.Write(content)
		})
	}
	mux.HandleFunc("GET /api/traces", func(w http.ResponseWriter, r *http.Request) {
		index := rt.store.index()
		index.Sample = rt.rate
		sendJSON(w, index)
	})
	mux.HandleFunc("GET /api/traces/{id}", func(w http.ResponseWriter, r *http.Request) {
		data, ok := rt.store.detail(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		sendJSON(w, data)
	})
	mux.HandleFunc("GET /api/stages", func(w http.ResponseWriter, r *http.Request) {
		sendJSON(w, rt.Metrics())
	})
	rt.ingestionRoutes(mux)
	address := rt.address
	_, port, _ := net.SplitHostPort(address)
	local := "localhost:" + port
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != address && r.Host != local || r.Header.Get("Origin") != "" && r.Header.Get("Origin") != "http://"+r.Host {
			http.Error(w, "local only", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
		mux.ServeHTTP(w, r)
	})
}
func sendJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(data)
}

// StartAdmin starts the local administration server on a separate loopback
// listener. It never changes application routes or turns on an exporter.
func (rt *Runtime) StartAdmin(port int) error {
	if rt.store == nil {
		return errors.New("admin panel requires local telemetry")
	}
	if port < 0 || port > 65535 {
		return errors.New("invalid Seagull admin panel port")
	}
	rt.adminMu.Lock()
	defer rt.adminMu.Unlock()
	if err := rt.ctx.Err(); err != nil {
		return err
	}
	if rt.server != nil {
		return errors.New("Seagull admin panel already running")
	}
	ln, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("Seagull admin panel port: %w", err)
	}
	rt.address = ln.Addr().String()
	srv := &http.Server{
		Handler: rt.routes(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	done := make(chan struct{})
	rt.server, rt.served = srv, done
	go func() {
		err := srv.Serve(ln)
		close(done)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Seagull admin panel stopped: %v", err)
			rt.adminMu.Lock()
			if rt.server == srv {
				rt.server, rt.address = nil, ""
			}
			rt.adminMu.Unlock()
		}
	}()
	return nil
}

// StopAdmin releases the port. It can be called repeatedly. Existing RPC
// sessions, telemetry collection and local history continue uninterrupted.
func (rt *Runtime) StopAdmin(ctx context.Context) error {
	rt.adminMu.Lock()
	defer rt.adminMu.Unlock()
	srv := rt.server
	if srv == nil {
		return nil
	}
	rt.server, rt.address = nil, ""
	// Serve can start after Shutdown. Wait until it has closed the listener
	// so the caller can immediately reuse the same port.
	defer func() { <-rt.served; rt.served = nil }()
	if err := srv.Shutdown(ctx); err != nil {
		return errors.Join(err, srv.Close())
	}
	return nil
}
