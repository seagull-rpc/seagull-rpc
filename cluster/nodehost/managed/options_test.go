package managed

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	nodeseagull "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
)

func TestNodeClientHookUsesCustomSerializer(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	authority, err := nodeseagull.Open(dir, nodehost.Profiles{"chat": {"Chat"}})
	if err != nil {
		t.Fatal(err)
	}
	credential := filepath.Join(t.TempDir(), "node.json")
	if err := authority.Issue("chat", "node1", credential); err != nil {
		t.Fatal(err)
	}
	gateway := cluster.New("v1", rpc.NewRegistry())
	gateway.Register(service("Chat"), cluster.Access{})
	mux := http.NewServeMux()
	options, err := nodeseagull.Server(dir, nil)(mux)
	if err != nil {
		t.Fatal(err)
	}
	options.Serializer = jsoncodec.Serializer{}
	closeServer, err := authority.Authority.ServeWithOptions(t.Context(), gateway, nil, options)
	if err != nil {
		t.Fatal(err)
	}
	defer closeServer()
	host := httptest.NewServer(mux)
	defer host.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	called := make(chan struct{}, 1)
	result := make(chan error, 1)
	go func() {
		result <- run(ctx, "v1", "chat", []string{"-config", credential, "-server", host.URL, "-transport", "ws"}, &nodehost.Plan{
			Client: func(base, profile string, pin []byte) (nodehost.ClientOptions, error) {
				if base != host.URL || profile != "ws" {
					return nodehost.ClientOptions{}, errors.New("wrong connection parameters")
				}
				select {
				case called <- struct{}{}:
				default:
				}
				return nodeseagull.Client(base, profile, pin, nodehost.ClientOptions{Serializer: jsoncodec.Serializer{}})
			},
			Build: func(context.Context) ([]rpc.Service, func() error, error) {
				return []rpc.Service{service("Chat")}, func() error { return nil }, nil
			},
		})
	}()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, ok := gateway.Nodes()["node1"]; ok {
			break
		}
		select {
		case err := <-result:
			t.Fatalf("node exited before joining: %v", err)
		case <-deadline.C:
			t.Fatal("node did not join")
		case <-ticker.C:
		}
	}
	select {
	case <-called:
	default:
		t.Fatal("NodeClient was not called")
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node did not stop")
	}
}
