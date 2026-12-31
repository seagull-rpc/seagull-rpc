package seagull

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
)

func ids(ps []transport.Provider) []string {
	var out []string
	for _, p := range ps {
		out = append(out, p.ID())
	}
	return out
}

func TestQUICCandidateScope(t *testing.T) {
	for url, want := range map[string]string{
		"ws://127.0.0.1:8787/nodes":  "127.0.0.1",
		"wss://[::1]/rpc":            "::1",
		"wss://service.example/rpc":  "",
		"ws://192.0.2.20:8787/nodes": "",
	} {
		cfg := quicConfig(quic.Config{}, url, false)
		if cfg.BindIP != want || !cfg.HostOnly || !cfg.IncludeLoopback {
			t.Fatalf("%s: bind %q, want %q", url, cfg.BindIP, want)
		}
	}
}

func TestBootstrapAndCapabilities(t *testing.T) {
	if _, err := (ClientConfig{URL: "ws://localhost", Upgrade: "unknown"}).providers(); err == nil {
		t.Fatal("invalid capability accepted")
	}
	providers, priorities := ServerConfig{}.providers()
	if providers[0].ID() != WS ||
		!slices.Equal(ids(providers), []string{WS, WebRTC, QUIC}) ||
		priorities[WS] <= 0 || priorities[WS] >= priorities[WebRTC] ||
		priorities[WebRTC] >= priorities[QUIC] {
		t.Fatal(ids(providers), priorities)
	}
	for _, profile := range []string{WS, WebRTC, QUIC} {
		cfg := ClientConfig{URL: "ws://localhost", Upgrade: profile}
		a, err := cfg.providers()
		if err != nil {
			t.Fatal(err)
		}
		b, err := cfg.providers()
		if err != nil {
			t.Fatal(err)
		}
		want := []string{WS}
		if profile != WS {
			want = append(want, profile)
		}
		if !slices.Equal(ids(a), want) || !slices.Equal(ids(b), want) {
			t.Fatal(ids(a), ids(b))
		}
		for i := range a {
			if a[i] == b[i] {
				t.Fatal("provider shared across sessions")
			}
		}
	}
}

type bootstrapWrapper struct{ transport.Provider }

func (bootstrapWrapper) Handle() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }
}

func TestServerMountsWrappedBootstrap(t *testing.T) {
	transportWrapper := bootstrapWrapper{ws.New(ws.Config{})}
	srv := NewServer(ServerConfig{Providers: []transport.Provider{transportWrapper}})
	defer srv.Close()
	rr := httptest.NewRecorder()
	srv.Handle()(rr, httptest.NewRequest("GET", "/rpc", nil))
	if rr.Code != http.StatusAccepted {
		t.Fatalf("wrapper was skipped: %v", rr.Code)
	}
}
