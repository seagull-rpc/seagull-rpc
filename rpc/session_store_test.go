package rpc

import (
	"context"
	"errors"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

type rejectingStore struct{ SessionStore }

func (rejectingStore) Apply(Change) error { return errors.New("failed write") }
func TestSessionStoreFactoryAndRevisions(t *testing.T) {
	ep := new(Endpoint)
	store := NewMemoryStore()
	if err := ep.InitStore(drivercontrol.Key{}, t.Context(), "sid", func(ctx context.Context, id string) (SessionStore, error) {
		if id != "sid" {
			t.Fatal(id)
		}
		return store, nil
	}, Guest, false); err != nil {
		t.Fatal(err)
	}
	r := Request{Session: ep.State()}
	var ack Ack
	if err := applyReplica(r, &Change{"user", "A", 2}, &ack); err != nil || ack.Revision != 2 || store.Get("user") != "A" || ep.State().ReadOnly().Get("user") != "A" {
		t.Fatal(err, ack)
	}
	if err := applyReplica(r, &Change{"user", "B", 4}, &ack); err == nil || store.Get("user") != "A" {
		t.Fatal("revision gap accepted")
	}
	r.Session = &Session{values: rejectingStore{store}}
	ack = Ack{}
	if err := applyReplica(r, &Change{"user", "B", 1}, &ack); err == nil || ack.Revision != 0 || r.Session.revision != 0 {
		t.Fatal("failed update acknowledged")
	}
}
