package client

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/endpoint"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
)

type inventoryConn struct {
	channel.Conn
	mu      sync.Mutex
	stats   channel.Stats
	changed chan struct{}
}

func (c *inventoryConn) Stats() channel.Stats { c.mu.Lock(); defer c.mu.Unlock(); return c.stats }
func (c *inventoryConn) move(transport string, epoch uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.changed
	c.changed = make(chan struct{})
	c.stats.Transport, c.stats.Epoch, c.stats.Changed = transport, epoch, c.changed
	close(old)
}

func TestInventoryObservesCustomChannelChanges(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	inv := inspect.New()
	owner := inv.StartOwned(inspect.Session{ID: "session", Side: "client", Transport: "custom", Epoch: 1, Role: "guest"}, false)
	if owner == nil {
		t.Fatal("missing owner")
	}
	changed := make(chan struct{})
	c := &inventoryConn{changed: changed, stats: channel.Stats{ID: "session", Transport: "custom", Epoch: 1, Changed: changed}}
	endpoint.WatchPaths(ctx, c, owner)
	c.move("next", 2)
	deadline := time.After(time.Second)
	for {
		rows := inv.Sessions()
		if len(rows) == 1 && rows[0].Transport == "next" && rows[0].Epoch == 2 && len(rows[0].Paths) == 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("missing path change: %+v", rows)
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	owner.End()
	rows := inv.Sessions()
	if rows[0].State != "closed" || rows[0].Paths[1].EndedAt.IsZero() {
		t.Fatalf("missing close: %+v", rows)
	}
}
