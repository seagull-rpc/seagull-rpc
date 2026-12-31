package cluster

import (
	"fmt"
	"io"
	"log"
	"strings"
	"testing"
	"time"

	messagepack "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func BenchmarkPlacement(b *testing.B) {
	r := rpc.Request{Context: b.Context()}.WithOrigin(rpc.Origin{Caller: rpc.EndpointMeta{ID: "session"}, Values: map[string]string{"role": "reader"}}, nil)
	service := chainService("Store", func(r rpc.Request, q *query, out *reply) error { return nil })
	g := New("micro", rpc.NewRegistry())
	access := &Access{}
	g.Register(service, Access{})
	b.Run("no_nodes", func(b *testing.B) {
		q, out := &query{}, &reply{}
		b.ReportAllocs()
		for b.Loop() {
			if handled, err := g.dispatch(access, r, "Store.Run", q, out, nil); handled || err != nil {
				b.Fatal(handled, err)
			}
		}
	})
	b.Run("origin", func(b *testing.B) {
		access := Access{Read: []string{"role"}}
		b.ReportAllocs()
		for b.Loop() {
			if len(invocationOrigin(r, "token", access).Values) != 1 {
				b.Fatal("snapshot")
			}
		}
	})
	b.Run("marshal128", func(b *testing.B) {
		msg := &rpc.Message{ID: 1, Func: "Store.Run", Args: query{Action: strings.Repeat("x", 128)}}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := messagepack.Marshal(msg); err != nil {
				b.Fatal(err)
			}
		}
	})
	workers := make([]*Worker, 8)
	for i := range workers {
		workers[i] = NewWorker("micro", 8, service)
	}
	chainWorker(b, b.Context(), g, func(*rpc.Registry) {}, workers...)
	for _, mode := range []struct{ name, key string }{{"least_busy", ""}, {"key", "group"}} {
		b.Run(mode.name+"_8", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				g.mu.Lock()
				w, _ := g.chooseLocked("Store", mode.key)
				g.mu.Unlock()
				if w == nil {
					b.Fatal("no provider")
				}
			}
		})
	}
	b.Run("reserve_release_8", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			w, tok := g.reserve("Store", "", r, access)
			if w == nil {
				b.Fatal(tok)
			}
			g.release(w, tok)
		}
	})
}

func BenchmarkNestedCalls(b *testing.B) {
	old := log.Writer()
	log.SetOutput(io.Discard)
	b.Cleanup(func() { log.SetOutput(old) })
	for _, tc := range []struct {
		label, want string
		nodes       []string
		hops        int
	}{
		{"local", "abc", nil, 2}, {"B", "aBc", []string{"B"}, 6},
		{"A_C", "AbC", []string{"A", "C"}, 8}, {"A_B_C", "ABC", []string{"A", "B", "C"}, 12},
		{"one_slot", "Abc", []string{"ABC"}, 6},
	} {
		b.Run(tc.label, func(b *testing.B) {
			g, conn := newChain(b, tc.nodes)
			count := func() uint64 {
				var n uint64
				for _, s := range g.Nodes() {
					n += s.Calls
				}
				return n
			}
			call := func() error {
				var out reply
				if err := conn.Call(b.Context(), "A.Run", query{}, &out); err != nil {
					return err
				}
				if out.Text != tc.want {
					return fmt.Errorf("execution %s, want %s", out.Text, tc.want)
				}
				return nil
			}
			if err := call(); err != nil {
				b.Fatal(err)
			}
			startCount := count()
			samples := make([]int64, min(1_000_000, b.N))
			var total, peak int64
			b.ReportAllocs()
			b.ResetTimer()
			cpu0 := benchCPU()
			start := time.Now()
			for i := 0; i < b.N; i++ {
				t := time.Now()
				if err := call(); err != nil {
					b.Fatal(err)
				}
				ns := time.Since(t).Nanoseconds()
				if i < len(samples) {
					samples[i] = ns
				}
				total += ns
				peak = max(peak, ns)
			}
			elapsed := time.Since(start)
			cpu := benchCPU() - cpu0
			b.StopTimer()
			waitIdle(b, g)
			remote := count() - startCount
			reportWorkload(b, samples, elapsed, total, peak, cpu0, cpu, 0, float64(3*b.N)-float64(remote), float64(remote), float64(tc.hops*b.N))
		})
	}
}
