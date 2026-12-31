package virtual

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type stub struct{ rpc.Codec }

func (stub) Close() error { return nil }

func TestOneClientPerLogicalSession(t *testing.T) {
	var created atomic.Int32
	l := New(rpc.NewRegistry(), func(s *rpc.Session) *rpc.Session { created.Add(1); return s })
	first := rpc.NewEndpoint(stub{}, nil)
	second := rpc.NewEndpoint(stub{}, nil)
	defer first.Close()
	defer second.Close()
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() { l.forPeer(first) })
	}
	wg.Wait()
	one := l.forPeer(first)
	other := l.forPeer(second)
	if created.Load() != 2 || one.client == other.client || one.client == first.State() {
		t.Fatal("clients were not isolated")
	}
	if err := one.session.Set(t.Context(), "user", "foreign"); err == nil || first.State().Get("user") != "" {
		t.Fatal("server session changed")
	}
	first.Close()
	deadline := time.Now().Add(time.Second)
	for {
		if _, ok := l.clients.Load(first); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("state survived session termination")
		}
		time.Sleep(time.Millisecond)
	}
	if l.forPeer(second) != other {
		t.Fatal("second session lost state")
	}
}
