package inspect

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

func TestContextAndSessionHistory(t *testing.T) {
	i := New()
	type provider struct{ telemetry.Provider }
	ctx := With(telemetry.WithProvider(t.Context(), provider{}), i)
	if From(context.Background()) != nil || From(ctx) != i || From(telemetry.WithProvider(ctx, nil)) != nil {
		t.Fatal("context inventory")
	}
	i.SessionStart(Session{ID: "session-1", Side: "server", Transport: "ws", Epoch: 1})
	i.Identity("session-1", "opaque-id", "guest")
	i.Identity("session-1", "opaque-id", "user")
	i.SessionPath("session-1", "quic", 2)
	i.Identity("session-1", "", "")
	i.SessionEnd("session-1")
	got := i.Sessions()
	if len(got) != 1 || got[0].State != "closed" || got[0].Transport != "quic" || len(got[0].Paths) != 2 || got[0].Paths[0].EndedAt.IsZero() || got[0].EndedAt.IsZero() {
		t.Fatalf("snapshot: %+v", got)
	}
	want := []string{"connect", "login", "role", "logout", "disconnect"}
	if len(got[0].Events) != len(want) {
		t.Fatalf("events %+v", got[0].Events)
	}
	for n, k := range want {
		if got[0].Events[n].Kind != k {
			t.Fatalf("events %+v", got[0].Events)
		}
	}
	got[0].Events[0].Kind = "changed"
	got[0].Paths[0].Transport = "changed"
	again := i.Sessions()
	if again[0].Events[0].Kind != "connect" || again[0].Paths[0].Transport != "ws" {
		t.Fatal("snapshot aliases inventory")
	}
	i.Identity("session-1", "late", "admin")
	i.SessionPath("session-1", "later", 3)
	if i.Sessions()[0].Transport != "quic" || i.Sessions()[0].UserID != "" {
		t.Fatal("closed session changed")
	}
}

func TestBoundedRetentionAndNodeSnapshot(t *testing.T) {
	i := New()
	i.SessionStart(Session{ID: "active", Side: "server"})
	for n := 0; n < MaxSessions; n++ {
		id := fmt.Sprint(n)
		i.SessionStart(Session{ID: id, Side: "server"})
		i.SessionEnd(id)
	}
	got := i.Sessions()
	if len(got) != MaxSessions || got[0].ID != "active" || got[1].ID != "1" {
		t.Fatalf("retention len=%d first=%s", len(got), got[0].ID)
	}
	for n := 0; n < MaxHistory+8; n++ {
		i.SessionPath("active", "path", uint64(n))
		i.Identity("active", fmt.Sprint(n), "user")
	}
	active := i.Sessions()[0]
	if len(active.Paths) != MaxHistory || len(active.Events) != MaxHistory {
		t.Fatalf("unbounded %+v", active)
	}
	source := []Node{{ID: "node", Services: []string{"Chat"}}}
	removeOld := i.NodeSource(func() []Node { _ = i.Sessions(); return source })
	nodes := i.Nodes()
	if len(nodes) != 1 || len(nodes[0].Services) != 1 {
		t.Fatal(nodes)
	}
	nodes[0].Services[0] = "changed"
	if i.Nodes()[0].Services[0] != "Chat" {
		t.Fatal("node snapshot aliases source")
	}
	removeNew := i.NodeSource(func() []Node { return []Node{{ID: "new"}} })
	removeOld()
	if got := i.Nodes(); len(got) != 1 || got[0].ID != "new" {
		t.Fatal("old source removed new registration", got)
	}
	removeNew()
	if i.Nodes() == nil || len(i.Nodes()) != 0 {
		t.Fatal("nil source")
	}
}

func TestKeysAndConcurrentSnapshots(t *testing.T) {
	i := New()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	i.SetKeys("client", []Key{{Generation: 0, Fingerprint: a}})
	i.SetKeys("node", []Key{{Generation: 1, Fingerprint: b}})
	i.SetKeys("client", []Key{{Fingerprint: "not-a-fingerprint"}})
	keys := i.Keys()
	if len(keys) != 2 || keys[0].Scope != "client" || keys[0].Fingerprint != a || keys[1].Scope != "node" {
		t.Fatal(keys)
	}
	keys[0].Fingerprint = b
	if i.Keys()[0].Fingerprint != a {
		t.Fatal("key snapshot aliases inventory")
	}
	i.SessionStart(Session{ID: "s", Side: "server"})
	var wg sync.WaitGroup
	for n := 0; n < 8; n++ {
		wg.Go(func() {
			for j := 0; j < 100; j++ {
				i.SessionPath("s", "ws", uint64(j))
				i.Identity("s", "id", "role")
				_ = i.Sessions()
				_ = i.Nodes()
				_ = i.Keys()
			}
		})
	}
	wg.Wait()
	i.SessionEnd("s")
}

func TestInvalidAndOversizedSnapshotsAreIgnored(t *testing.T) {
	i := New()
	i.SessionStart(Session{ID: strings.Repeat("x", 129), Side: "server"})
	if len(i.Sessions()) != 0 {
		t.Fatal("oversized session ID accepted")
	}
	i.SessionStart(Session{ID: "s", Side: "server", Transport: "ws"})
	i.SessionPath("s", "ws://127.0.0.1/private", 2)
	i.Identity("s", "user\nprivate", "user")
	if s := i.Sessions()[0]; s.Transport != "ws" || s.UserID != "" {
		t.Fatalf("invalid snapshot accepted: %+v", s)
	}
	i.SetKeys("client", []Key{{Fingerprint: strings.Repeat("a", 64)}})
	i.SetKeys("client", make([]Key, MaxKeys+1))
	if len(i.Keys()) != 1 {
		t.Fatal("oversized keys replaced the existing snapshot")
	}
}

func TestFullInventoryDoesNotEvictActiveSessions(t *testing.T) {
	i := New()
	for n := 0; n < MaxSessions; n++ {
		i.SessionStart(Session{ID: fmt.Sprint(n), Side: "server"})
	}
	i.SessionStart(Session{ID: "overflow", Side: "server"})
	if got := i.Sessions(); len(got) != MaxSessions || got[0].ID != "0" {
		t.Fatal("an active session was evicted")
	}
	i.SessionEnd("0")
	i.SessionStart(Session{ID: "overflow", Side: "server"})
	if got := i.Sessions(); len(got) != MaxSessions || got[len(got)-1].ID != "overflow" || got[0].ID != "1" {
		t.Fatal("ended session was not evicted")
	}
}

func TestClientOwnerCannotOverwritePromotedServer(t *testing.T) {
	i := New()
	client := i.StartOwned(Session{ID: "same", Side: "client", Transport: "ws", Epoch: 1, Role: "guest"}, false)
	if client == nil {
		t.Fatal("missing client owner")
	}
	client.Role("editor")
	server := i.StartOwned(Session{ID: "same", Side: "server", Transport: "ws", Epoch: 1, Role: "reader", UserID: "server-user"}, true)
	if server == nil {
		t.Fatal("server did not take ownership")
	}
	client.Path("fake", 99)
	client.Role("admin")
	client.End()
	got := i.Sessions()
	if len(got) != 1 || got[0].Side != "server" || got[0].UserID != "server-user" || got[0].Role != "reader" || got[0].State != "active" || got[0].Transport != "ws" {
		t.Fatalf("client changed server: %+v", got)
	}
	if i.StartOwned(Session{ID: "same", Side: "client"}, false) != nil {
		t.Fatal("client replaced server")
	}
	server.Path("webrtc", 2)
	server.End()
	got = i.Sessions()
	if got[0].State != "closed" || got[0].Transport != "webrtc" || len(got[0].Paths) != 2 {
		t.Fatalf("server lifecycle: %+v", got)
	}
}

func TestConcurrentOwnerPromotion(t *testing.T) {
	for range 100 {
		i := New()
		client := i.StartOwned(Session{ID: "same", Side: "client", Transport: "ws"}, false)
		var wg sync.WaitGroup
		wg.Go(func() {
			for n := 0; n < 10; n++ {
				client.Path("client", uint64(n))
				client.Role("guest")
			}
			client.End()
		})
		server := i.StartOwned(Session{ID: "same", Side: "server", UserID: "owner", Role: "editor", Transport: "server"}, true)
		wg.Wait()
		if server == nil {
			t.Fatal("server owner missing")
		}
		rows := i.Sessions()
		if len(rows) != 1 || rows[0].Side != "server" || rows[0].State != "active" || rows[0].UserID != "owner" || rows[0].Role != "editor" || rows[0].Transport != "server" {
			t.Fatalf("stale client changed server: %+v", rows)
		}
	}
}
