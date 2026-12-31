package seagull

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type input struct{ Text string }
type output struct{ Text string }
type incompatibleInput struct{ Number int }

func incompatibleService() rpc.Service {
	return rpc.ServiceFunc(func(r *rpc.Registry) {
		rpc.Bind(r, "Chat.Run", func(_ rpc.Request, _ *incompatibleInput, _ *output) error { return nil })
	})
}

func service(name string) rpc.Service {
	return rpc.ServiceFunc(func(r *rpc.Registry) {
		rpc.Bind(r, name+".Run", func(_ rpc.Request, q *input, out *output) error { out.Text = q.Text; return nil })
	})
}
func TestCredentialsAndLiveJoin(t *testing.T) {
	dir := t.TempDir()
	profiles := nodehost.Profiles{"both": {"Chat", "Auth"}, "chat": {"Chat"}}
	a, err := Open(filepath.Join(dir, "authority"), profiles)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "node.json")
	if err = a.Issue("both", "node1", path); err != nil {
		t.Fatal(err)
	}
	cred, err := nodehost.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if cred.ID != "node1" || cred.Profile != "both" {
		t.Fatal(cred)
	}
	if err = a.Issue("both", "node1", filepath.Join(dir, "duplicate.json")); err == nil {
		t.Fatal("duplicate ID accepted")
	}
	if err = a.Issue("chat", "other", path); err == nil {
		t.Fatal("overwrote credential")
	}
	if _, err = os.Stat(filepath.Join(dir, "authority", "node-other.json")); !os.IsNotExist(err) {
		t.Fatal("orphan record", err)
	}
	for _, p := range []string{path, filepath.Join(dir, "authority", "node-node1.json"), filepath.Join(dir, "authority", "server.key")} {
		info, err := os.Stat(p)
		if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0600) {
			t.Fatalf("permissions %s: %v %v", p, info, err)
		}
	}
	g := cluster.New("v1", rpc.NewRegistry())
	g.Register(service("Chat"), cluster.Access{})
	g.Register(service("Auth"), cluster.Access{})
	mux := http.NewServeMux()
	rt, err := dev.Local(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	inventory := inspect.From(rt.Context())
	closeBus, err := a.Serve(rt.Context(), mux, g, nil, rpc.Compression{Mode: rpc.CompressionZstd})
	if err != nil {
		t.Fatal(err)
	}
	defer closeBus()
	host := httptest.NewServer(mux)
	defer host.Close()
	cfg, dialer, err := Settings(host.URL, cred)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for name, w := range map[string]*cluster.Worker{"subset": cluster.NewWorker("v1", 1, service("Chat")), "wrong version": cluster.NewWorker("v2", 1, service("Chat"), service("Auth")), "capacity": cluster.NewWorker("v1", 0, service("Chat"), service("Auth")), "contract": cluster.NewWorker("v1", 1, incompatibleService(), service("Auth")), "extra": cluster.NewWorker("v1", 1, service("Chat"), service("Auth"), service("Other"))} {
		t.Run(name, func(t *testing.T) {
			c, err := w.Connect(ctx, cfg, dialer())
			if err == nil {
				c.Close()
				t.Fatal("invalid node joined")
			}
		})
	}
	wrong := cred
	wrong.Profile = "chat"
	wrongCfg, _, err := Settings(host.URL, wrong)
	if err != nil {
		t.Fatal(err)
	}
	// Advertise the real set under a changed profile. Authorization must
	// reject the inconsistent credential before considering the manifest.
	if c, err := cluster.NewWorker("v1", 1, service("Chat"), service("Auth")).Connect(ctx, wrongCfg, dialer()); err == nil {
		c.Close()
		t.Fatal("changed profile accepted")
	}
	bad := cred
	bad.Token = "0000000000000000000000000000000000000000000000000000000000000000"
	badCfg, _, _ := Settings(host.URL, bad)
	w := cluster.NewWorker("v1", 1, service("Chat"), service("Auth"))
	if c, err := w.Connect(ctx, badCfg, dialer()); err == nil {
		c.Close()
		t.Fatal("wrong secret accepted")
	}
	c, err := w.Connect(ctx, cfg, dialer())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	nodes := inventory.Nodes()
	if len(nodes) != 1 || nodes[0].ID != "node1" || nodes[0].SessionID != c.Session().ID() || nodes[0].Capacity != 1 || len(nodes[0].Services) != 2 {
		t.Fatalf("live node inventory: %+v", nodes)
	}
	want := rpc.CompressionStat{Known: true, Enabled: true, Algorithm: "zstd"}
	if local, remote := c.Session().Endpoint().CompressionStats(), g.Nodes()["node1"].Compression; local != want || remote != want {
		t.Fatalf("node compression: worker=%+v gateway=%+v", local, remote)
	}
	if dup, err := w.Connect(ctx, cfg, dialer()); err == nil {
		dup.Close()
		t.Fatal("duplicate active ID accepted")
	}
	// Credentials issued after listener startup are immediately valid.
	path2 := filepath.Join(dir, "node2.json")
	if err = a.Issue("chat", "node2", path2); err != nil {
		t.Fatal(err)
	}
	cred2, err := nodehost.Read(path2)
	if err != nil {
		t.Fatal(err)
	}
	cfg2, _, _ := Settings(host.URL, cred2)
	if c, err := cluster.NewWorker("v1", 1, service("Chat"), service("Auth")).Connect(ctx, cfg2, dialer()); err == nil {
		c.Close()
		t.Fatal("credential for a different profile accepted")
	}
	c2, err := cluster.NewWorker("v1", 1, service("Chat")).Connect(ctx, cfg2, dialer())
	if err != nil {
		t.Fatal(err)
	}
	c2.Close()
	if err = os.Remove(filepath.Join(dir, "authority", "node-node2.json")); err != nil {
		t.Fatal(err)
	}
	if c, err := cluster.NewWorker("v1", 1, service("Chat")).Connect(ctx, cfg2, dialer()); err == nil {
		c.Close()
		t.Fatal("removed credential accepted")
	}
	if err := closeBus(); err != nil {
		t.Fatal(err)
	}
	if nodes := inventory.Nodes(); len(nodes) != 0 {
		t.Fatalf("closed gateway retained node source: %+v", nodes)
	}
}
