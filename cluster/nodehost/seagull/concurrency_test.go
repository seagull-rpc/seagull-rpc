package seagull

import (
	"bytes"
	"crypto/ed25519"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestConcurrentOpenAndIssue(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	profiles := nodehost.Profiles{"chat": {"Chat"}}
	const n = 16
	authorities := make([]*Authority, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { authorities[i], errs[i] = Open(dir, profiles) })
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatal(i, err)
		}
		if !bytes.Equal(authorities[0].signer.Key.Public().(ed25519.PublicKey), authorities[i].signer.Key.Public().(ed25519.PublicKey)) {
			t.Fatal("different keys")
		}
	}
	outputs := t.TempDir()
	for i := range n {
		wg.Go(func() {
			errs[i] = authorities[i].Issue("chat", "same", filepath.Join(outputs, string(rune('a'+i))+".json"))
		})
	}
	wg.Wait()
	success := 0
	for i, err := range errs {
		if err == nil {
			success++
			c, e := nodehost.Read(filepath.Join(outputs, string(rune('a'+i))+".json"))
			if e != nil || c.ID != "same" {
				t.Fatal(c, e)
			}
		}
	}
	if success != 1 {
		t.Fatalf("successful issuances: %d", success)
	}
	for _, p := range []string{dir, outputs} {
		entries, err := os.ReadDir(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if len(entry.Name()) >= 10 && entry.Name()[:10] == ".nodehost-" {
				t.Fatalf("temporary file left after operation: %s", entry.Name())
			}
		}
	}
}
func TestConcurrentJoinAndReconnect(t *testing.T) {
	dir := t.TempDir()
	a, err := Open(filepath.Join(dir, "auth"), nodehost.Profiles{"chat": {"Chat"}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "node.json")
	if err = a.Issue("chat", "same", path); err != nil {
		t.Fatal(err)
	}
	cred, err := nodehost.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	g := cluster.New("v1", rpc.NewRegistry())
	g.Register(service("Chat"), cluster.Access{})
	mux := http.NewServeMux()
	closeBus, err := a.Serve(t.Context(), mux, g, nil)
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
	const n = 8
	connections := make([]*client.Client, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			connections[i], errs[i] = cluster.NewWorker("v1", 1, service("Chat")).Connect(t.Context(), cfg, dialer())
		})
	}
	close(start)
	wg.Wait()
	var winner *client.Client
	success := 0
	for i, err := range errs {
		if err == nil {
			winner = connections[i]
			success++
		}
	}
	if success != 1 || len(g.Nodes()) != 1 {
		t.Fatalf("successful joins=%d nodes=%v", success, g.Nodes())
	}
	winner.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := cluster.NewWorker("v1", 1, service("Chat")).Connect(t.Context(), cfg, dialer())
		if err == nil {
			defer c.Close()
			if len(g.Nodes()) != 1 {
				t.Fatal("reconnected node missing")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("old identity did not log out: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
