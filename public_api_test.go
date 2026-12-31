package seagull_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type fileStorage struct{}

func (fileStorage) Begin(context.Context, protocol.UploadMeta) (server.PendingFile, error) {
	return nil, errors.New("store not configured")
}

func TestExternalTransportComposition(t *testing.T) {
	var _ *quic.Provider = quic.New(quic.Config{ID: "quic", Mode: quic.ICE})
	x := ws.New(ws.Config{ID: "ws"})
	var handler http.HandlerFunc = x.Handle()
	router := http.NewServeMux()
	router.HandleFunc("GET /rpc-seagull", handler)
	srv, err := server.New(fileStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x, quic.New(quic.Config{ID: "quic", Mode: quic.ICE})}}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{ws.New(ws.Config{URL: "ws://127.0.0.1/rpc-seagull"}), quic.New(quic.Config{ID: "quic", Mode: quic.ICE})}}))
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
}

// startIntegrationServer mounts the server on an external router.
func startIntegrationServer(t *testing.T, linkConfig seagull.ServerConfig, config server.Config) (*server.Server, *httptest.Server) {
	t.Helper()
	if config.Authorize == nil {
		config.Authorize = func(context.Context, []byte) (server.Authorization, error) {
			return server.Authorization{}, nil
		}
	}
	link := seagull.NewServer(linkConfig)
	srv, err := server.New(fileStorage{}, link)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(context.Background(), config); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(link.Handle())
	t.Cleanup(func() { srv.Close(); host.Close() })
	return srv, host
}
