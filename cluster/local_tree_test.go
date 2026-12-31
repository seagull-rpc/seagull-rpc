package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Each step is an ordinary typed Go call; only the leaf is allowed to cross
// the private RPC boundary. Both executors use this exact implementation.
type treeLeaf interface {
	Get(rpc.Request) (int64, error)
}
type treeStep interface {
	Run(rpc.Request) (int64, error)
}
type localTree struct {
	next   treeStep
	leaf   treeLeaf
	visits *atomic.Uint64
}

func (n localTree) Run(r rpc.Request) (int64, error) {
	n.visits.Add(1)
	if n.next != nil {
		v, err := n.next.Run(r)
		return v + 1, err
	}
	v, err := n.leaf.Get(r)
	return v + 1, err
}

type treeLeafFunc func(rpc.Request) (int64, error)

func (f treeLeafFunc) Get(r rpc.Request) (int64, error) { return f(r) }
func makeTree(depth int, leaf treeLeaf, visits *atomic.Uint64) treeStep {
	var n treeStep
	for range depth {
		n = localTree{next: n, leaf: leaf, visits: visits}
	}
	return n
}

type treeFixture struct {
	g                                        *Gateway
	client                                   *client.Client
	local, remote, visits, callbacks, leaves atomic.Uint64
}

var privateLeaves = [...]string{"Dependency.Secret.Get", "Dependency.Audit.Get"}

func newLocalTree(t testing.TB, ctx context.Context, depth, callbacks int, mode string) *treeFixture {
	t.Helper()
	f := new(treeFixture)
	reg := rpc.NewRegistry()
	leaf := func(remote bool) treeLeaf {
		return treeLeafFunc(func(r rpc.Request) (int64, error) {
			var result int64
			for _, method := range privateLeaves[:callbacks] {
				if remote {
					var out reply
					if err := CallDependency(r, method, query{}, &out); err != nil {
						return 0, err
					}
					result += out.Count
				} else {
					f.leaves.Add(1)
					result++
				}
			}
			return result, nil
		})
	}
	handler := func(remote bool) chainHandler {
		tree := makeTree(depth, leaf(remote), &f.visits)
		return func(r rpc.Request, _ *query, out *reply) error {
			if remote {
				f.remote.Add(1)
			} else {
				f.local.Add(1)
			}
			v, err := tree.Run(r)
			out.Count = v
			return err
		}
	}
	if mode == "monolith" {
		chainService("Tree", handler(false)).RegisterRPC(reg)
	} else {
		f.g = New("tree", reg)
		f.g.Register(chainService("Tree", handler(false)), Access{})
		if mode == "node" {
			chainWorker(t, ctx, f.g, func(control *rpc.Registry) {
				for _, method := range privateLeaves[:callbacks] {
					BindDependency(f.g, control, "Tree", method, func(_ rpc.Request, _ *query, out *reply) error {
						f.callbacks.Add(1)
						f.leaves.Add(1)
						out.Count = 1
						return nil
					})
				}
			}, NewWorker("tree", 1, chainService("Tree", handler(true))))
		}
	}
	f.client = chainClient(t, ctx, reg)
	return f
}
func TestLocalTreeHopCounts(t *testing.T) {
	for _, depth := range []int{1, 2, 5, 10, 20, 50} {
		for _, mode := range []string{"monolith", "gateway", "node"} {
			for _, callbacks := range []int{0, 1, 2} {
				t.Run(fmt.Sprintf("depth=%d/%s/private=%d", depth, mode, callbacks), func(t *testing.T) {
					rt, recorder := localTrace(t)
					f := newLocalTree(t, rt.Context(), depth, callbacks, mode)
					ctx, span := rt.Telemetry("test").Start(rt.Context(), "root")
					root := trace.SpanContextFromContext(ctx)
					id := root.TraceID()
					req, release := f.client.Session().Endpoint().BeginRequestContext(ctx)
					var out reply
					err := f.client.Call(req, "Tree.Run", query{}, &out)
					release()
					span.End()
					if err != nil || out.Count != int64(depth+callbacks) {
						t.Fatalf("result=%+v err=%v", out, err)
					}
					wantRemote, wantCallback := uint64(0), uint64(0)
					if mode == "node" {
						wantRemote = 1
						wantCallback = uint64(callbacks)
					}
					if f.remote.Load() != wantRemote || f.local.Load() != 1-wantRemote || f.callbacks.Load() != wantCallback || f.visits.Load() != uint64(depth) || f.leaves.Load() != uint64(callbacks) {
						t.Fatalf("counts local=%d remote=%d steps=%d callbacks=%d leaves=%d", f.local.Load(), f.remote.Load(), f.visits.Load(), f.callbacks.Load(), f.leaves.Load())
					}
					if f.g != nil && mode == "node" {
						waitIdle(t, f.g)
						n := f.g.Nodes()["node-0"]
						if n.Calls != 1 || n.CallsByService["Tree"] != 1 {
							t.Fatalf("reservations: %+v", n)
						}
					}
					var clientSpans, serverSpans int
					names := map[string]int{}
					for _, s := range recorder.Started() {
						if s.SpanContext().TraceID() != id {
							continue
						}
						switch s.SpanKind() {
						case trace.SpanKindClient:
							clientSpans++
						case trace.SpanKindServer:
							serverSpans++
							names[s.Name()]++
						}
					}
					want := 1 + int(wantRemote) + int(wantCallback)
					if clientSpans != want || serverSpans != want || names["Tree.Run"] != 1+int(wantRemote) {
						t.Fatalf("RPC spans=%v client=%d server=%d want=%d per side", names, clientSpans, serverSpans, want)
					}
					executor := root
					for range 1 + wantRemote {
						executor = traceChild(t, recorder, executor, "Tree.Run", trace.SpanKindClient)
						executor = traceChild(t, recorder, executor, "Tree.Run", trace.SpanKindServer)
					}
					for i, method := range privateLeaves {
						wantCalls := 0
						if i < int(wantCallback) {
							wantCalls = 1
							outbound := traceChild(t, recorder, executor, method, trace.SpanKindClient)
							traceChild(t, recorder, outbound, method, trace.SpanKindServer)
						}
						if names[method] != wantCalls {
							t.Fatalf("private RPC spans %v, want first %d dependencies once", names, wantCallback)
						}
						if err := f.client.Call(t.Context(), method, query{}, &reply{}); err == nil {
							t.Fatal("private method exposed publicly", method)
						}
					}
					if err := f.client.Call(t.Context(), "Secret.Get", query{}, &reply{}); err == nil {
						t.Fatal("private service exposed publicly")
					}
				})
			}
		}
	}
}

func TestLocalTreePrivateConsumerDenied(t *testing.T) {
	reg := rpc.NewRegistry()
	g := New("deny", reg)
	local := func(rpc.Request, *query, *reply) error { return nil }
	g.Register(chainService("Tree", local), Access{})
	g.Register(chainService("Other", local), Access{})
	var callbacks atomic.Uint64
	chainWorker(t, t.Context(), g, func(control *rpc.Registry) {
		BindDependency(g, control, "Tree", "Dependency.Secret.Get", func(rpc.Request, *query, *reply) error { callbacks.Add(1); return nil })
	}, NewWorker("deny", 1, chainService("Other", func(r rpc.Request, q *query, out *reply) error {
		return CallDependency(r, "Dependency.Secret.Get", q, out)
	})))
	c := chainClient(t, t.Context(), reg)
	err := c.Call(t.Context(), "Other.Run", query{}, &reply{})
	if err == nil || callbacks.Load() != 0 {
		t.Fatal("unauthorized consumer reached private method", err, callbacks.Load())
	}
	waitIdle(t, g)
	if g.Nodes()["node-0"].Calls != 1 {
		t.Fatal("unexpected reservation")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// Synthetic equal-logic comparison. CPU is process-wide and heap/goroutines
// are snapshots, as in BenchmarkWorkload; setup is excluded from the timer.
func BenchmarkLocalTree(b *testing.B) {
	old := log.Writer()
	log.SetOutput(io.Discard)
	b.Cleanup(func() { log.SetOutput(old) })
	for _, depth := range []int{1, 2, 5, 10, 20, 50} {
		for _, mode := range []string{"monolith", "gateway", "node"} {
			for _, callbacks := range []int{0, 1, 2} {
				b.Run(fmt.Sprintf("depth=%d/%s/private=%d", depth, mode, callbacks), func(b *testing.B) {
					f := newLocalTree(b, b.Context(), depth, callbacks, mode)
					samples := make([]int64, min(b.N, 1000000))
					var total, maxLatency int64
					local0, remote0, callback0, visit0 := f.local.Load(), f.remote.Load(), f.callbacks.Load(), f.visits.Load()
					b.ReportAllocs()
					b.ResetTimer()
					cpu0 := benchCPU()
					start := time.Now()
					for i := 0; i < b.N; i++ {
						then := time.Now()
						var out reply
						err := f.client.Call(b.Context(), "Tree.Run", query{}, &out)
						d := time.Since(then).Nanoseconds()
						total += d
						if d > maxLatency {
							maxLatency = d
						}
						if i < len(samples) {
							samples[i] = d
						}
						if err != nil || out.Count != int64(depth+callbacks) {
							b.Fatalf("result=%+v err=%v", out, err)
						}
					}
					elapsed := time.Since(start)
					cpu := benchCPU() - cpu0
					b.StopTimer()
					local := f.local.Load() - local0
					remote := f.remote.Load() - remote0
					cb := f.callbacks.Load() - callback0
					visits := f.visits.Load() - visit0
					var wantRemote uint64
					if mode == "node" {
						wantRemote = uint64(b.N)
					}
					if local+remote != uint64(b.N) || remote != wantRemote || visits != uint64(depth*b.N) || cb != uint64(callbacks)*wantRemote {
						b.Fatal("invalid counts", local, remote, cb, visits)
					}
					reportWorkload(b, samples, elapsed, total, maxLatency, cpu0, cpu, 0, float64(local), float64(remote), 2*float64(uint64(b.N)+remote+cb))
					b.ReportMetric(float64(cb)/float64(b.N), "callbacks/op")
					b.ReportMetric(float64(visits)/float64(b.N), "steps/op")
				})
			}
		}
	}
}
