package cluster

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// Encrypted loopback WebSocket calls. SEAGULL_BENCH_MAX_CLIENTS (default 1),
// SEAGULL_BENCH_MAX_NODES (default 1), and SEAGULL_BENCH_CAPACITY (default
// 1024) bound resource use; connections are reused across rows per topology.
// Setup is excluded. Percentiles (ns) sample the first million calls; average
// and maximum include all calls. CPU is
// process user+system nanoseconds/op. heap-B and goroutines are end snapshots.
// local/op and remote/op count handler starts; hops/op counts logical one-way
// request/response RPC transfers, excluding control and stream data frames.
// RPC/s counts completed calls; errors abort the row after reporting.
type benchRequest struct {
	Payload []byte
	Work    int
}
type benchResponse struct {
	Payload []byte
	Value   uint64
	Count   int64
}
type benchFixture struct {
	processes     []processProbe
	clients       []*client.Client
	cfg           client.Config
	dial          func() channel.Dialer
	local, remote atomic.Uint64
}

func benchCompute(n int) uint64 {
	x := uint64(1)
	for i := 0; i < n; i++ {
		x = x*1664525 + 1013904223
	}
	return x
}
func (f *benchFixture) service(remote bool) rpc.ServiceFunc {
	return func(reg *rpc.Registry) {
		count := func() {
			if remote {
				f.remote.Add(1)
			} else {
				f.local.Add(1)
			}
		}
		rpc.Bind(reg, "Bench.Empty", func(_ rpc.Request, _ *struct{}, _ *struct{}) error { count(); return nil })
		rpc.Bind(reg, "Bench.Run", func(_ rpc.Request, q *benchRequest, out *benchResponse) error {
			count()
			out.Payload = q.Payload
			out.Value = benchCompute(q.Work)
			return nil
		})
		rpc.BindDuplex(reg, "Bench.Stream", func(_ rpc.Request, _ *benchRequest, s rpc.Duplex, out *benchResponse) error {
			count()
			var err error
			out.Count, err = io.Copy(io.Discard, s)
			return err
		})
	}
}
func benchEnv(name string, def, lo, hi int) int {
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < lo || n > hi {
		panic(fmt.Sprintf("invalid %s=%q (allowed %d..%d)", name, s, lo, hi))
	}
	return n
}
func newBenchFixture(b *testing.B, mode string, nodes, clients, capacity int) *benchFixture {
	b.Helper()
	f := new(benchFixture)
	reg := rpc.NewRegistry()
	if mode == "monolith" {
		f.service(false)(reg)
	} else {
		g := New("bench", reg)
		g.Register(f.service(false), Access{})
		if nodes > 0 && mode == "process" {
			f.startProcesses(b, g, nodes)
		} else if nodes > 0 {
			cfg, dial := listener(b, b.Context(), func(bus *server.Server) *rpc.Registry {
				return g.Control(bus, func(_ string, service string) bool { return service == "Bench" })
			})
			for i := 0; i < nodes; i++ {
				cfg.Credentials = []byte(fmt.Sprintf("node-%d", i))
				c, err := NewWorker("bench", capacity, f.service(true)).Connect(b.Context(), cfg, dial())
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = c.Close() })
			}
		}
	}
	cfg, dial := listener(b, b.Context(), func(*server.Server) *rpc.Registry { return reg })
	cfg.Credentials = []byte("bench-client")
	cfg.Registry = rpc.NewRegistry()
	f.cfg, f.dial = cfg, dial
	f.addClients(b, clients)
	return f
}
func (f *benchFixture) addClients(b *testing.B, clients int) {
	b.Helper()
	for len(f.clients) < clients {
		c, err := client.New(f.dial())
		if err != nil {
			b.Fatal(err)
		}
		if err = c.Start(b.Context(), f.cfg); err != nil {
			b.Fatal(err)
		}
		f.clients = append(f.clients, c)
		b.Cleanup(func() { _ = c.Close() })
	}
}

// The OS counter is optional. Skip that metric on unsupported targets.
var benchCPU = func() int64 { return -1 }

func runBenchWorkload(b *testing.B, f *benchFixture, concurrency, size, work int, stream bool) {
	b.Helper()
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte((i*31 + i/251) % 251)
	}
	want := benchCompute(work)
	samples := make([]int64, min(b.N, 1000000))
	var next atomic.Int64
	var failures atomic.Uint64
	var totalLatency atomic.Int64
	var maxLatency atomic.Int64
	var firstErr string
	var errMu sync.Mutex
	local0, remote0 := f.local.Load(), f.remote.Load()
	workersBefore := f.snapshot(b)
	b.ReportAllocs()
	b.SetBytes(int64(size))
	b.ResetTimer()
	cpu0 := benchCPU()
	start := time.Now()
	var wg sync.WaitGroup
	for worker := 0; worker < concurrency; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := f.clients[id]
			for {
				n := int(next.Add(1) - 1)
				if n >= b.N {
					return
				}
				then := time.Now()
				var err error
				if stream {
					var s *rpc.Stream
					s, err = c.OpenStream(b.Context(), "Bench.Stream", benchRequest{})
					if err == nil {
						_, err = s.Write(payload)
						if err == nil {
							err = s.CloseWrite()
						}
						if err == nil {
							var out benchResponse
							err = s.Result(&out)
							if err == nil && out.Count != int64(size) {
								err = fmt.Errorf("stream size: got %d, want %d", out.Count, size)
							}
						}
						_ = s.Close()
					}
				} else if work == -1 {
					err = c.Call(b.Context(), "Bench.Empty", struct{}{}, &struct{}{})
				} else {
					var out benchResponse
					err = c.Call(b.Context(), "Bench.Run", benchRequest{Payload: payload, Work: work}, &out)
					if err == nil && (out.Value != want || !bytes.Equal(out.Payload, payload)) {
						err = fmt.Errorf("invalid response: size %d value %d", len(out.Payload), out.Value)
					}
				}
				d := time.Since(then).Nanoseconds()
				totalLatency.Add(d)
				for old := maxLatency.Load(); d > old && !maxLatency.CompareAndSwap(old, d); old = maxLatency.Load() {
				}
				if n < len(samples) {
					samples[n] = d
				}
				if err != nil {
					failures.Add(1)
					errMu.Lock()
					if firstErr == "" {
						firstErr = err.Error()
					}
					errMu.Unlock()
				}
			}
		}(worker)
	}
	wg.Wait()
	elapsed := time.Since(start)
	cpu := benchCPU() - cpu0
	b.StopTimer()
	local, remote := f.local.Load()-local0, f.remote.Load()-remote0
	if len(f.processes) > 0 {
		workersAfter := f.snapshot(b)
		remote = workersAfter.calls - workersBefore.calls
		workersAfter.report(b, workersBefore)
	}
	reportWorkload(b, samples, elapsed, totalLatency.Load(), maxLatency.Load(), cpu0, cpu, failures.Load(), float64(local), float64(remote), 2*float64(b.N)+2*float64(remote))
	if failures.Load() > 0 {
		b.Fatalf("%d request errors; first: %s", failures.Load(), firstErr)
	}
	if local+remote != uint64(b.N) {
		b.Fatalf("handler count: local %d remote %d, calls %d", local, remote, b.N)
	}
}

func reportWorkload(b *testing.B, samples []int64, elapsed time.Duration, total, maxLatency, cpu0, cpu int64, failures uint64, local, remote, hops float64) {
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	quant := func(p int) float64 {
		if len(samples) == 0 {
			return 0
		}
		return float64(samples[(len(samples)*p+99)/100-1])
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "RPC/s")
	b.ReportMetric(quant(50), "p50-ns")
	b.ReportMetric(quant(95), "p95-ns")
	b.ReportMetric(quant(99), "p99-ns")
	b.ReportMetric(float64(total)/float64(b.N), "avg-ns")
	b.ReportMetric(float64(maxLatency), "max-ns")
	b.ReportMetric(float64(failures), "errors")
	b.ReportMetric(float64(local)/float64(b.N), "local/op")
	b.ReportMetric(float64(remote)/float64(b.N), "remote/op")
	b.ReportMetric(hops/float64(b.N), "hops/op")
	if cpu0 >= 0 && cpu >= 0 {
		b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
	}
	b.ReportMetric(float64(m.HeapAlloc), "heap-B")
	b.ReportMetric(float64(runtime.NumGoroutine()), "goroutines")
}

func BenchmarkWorkload(b *testing.B) {
	// Stream RPCs may create a reverse carrier per invocation.
	old := log.Writer()
	log.SetOutput(io.Discard)
	b.Cleanup(func() { log.SetOutput(old) })
	maxNodes := benchEnv("SEAGULL_BENCH_MAX_NODES", 1, 0, 8)
	capacity := benchEnv("SEAGULL_BENCH_CAPACITY", 1024, 1, 1024)
	for _, top := range []struct {
		name  string
		nodes int
	}{{"monolith", 0}, {"gateway", 0}, {"gateway", 1}} {
		if top.nodes > maxNodes {
			continue
		}
		b.Run(fmt.Sprintf("%s/nodes=%d", top.name, top.nodes), func(b *testing.B) {
			f := newBenchFixture(b, top.name, top.nodes, 1, capacity)
			b.Run("empty", func(b *testing.B) { runBenchWorkload(b, f, 1, 0, -1, false) })
			for _, size := range []int{0, 128, 1024, 16384, 262144, 1048576} {
				b.Run(fmt.Sprintf("dto=%d", size), func(b *testing.B) { runBenchWorkload(b, f, 1, size, 0, false) })
			}
			for _, work := range []int{1000, 100000, 1000000} {
				b.Run(fmt.Sprintf("cpu=%d", work), func(b *testing.B) { runBenchWorkload(b, f, 1, 0, work, false) })
			}
			b.Run("stream=65536", func(b *testing.B) { runBenchWorkload(b, f, 1, 65536, 0, true) })
		})
	}
}
func BenchmarkWorkloadParallel(b *testing.B) {
	maxClients := benchEnv("SEAGULL_BENCH_MAX_CLIENTS", 1, 1, 500)
	maxNodes := benchEnv("SEAGULL_BENCH_MAX_NODES", 1, 0, 8)
	capacity := benchEnv("SEAGULL_BENCH_CAPACITY", 1024, 1, 1024)
	for _, nodes := range []int{0, 1, 2, 4, 8} {
		if nodes > maxNodes {
			continue
		}
		b.Run(fmt.Sprintf("nodes=%d", nodes), func(b *testing.B) {
			f := newBenchFixture(b, "gateway", nodes, 1, capacity)
			for _, clients := range []int{1, 10, 50, 100, 500} {
				if clients > maxClients {
					continue
				}
				f.addClients(b, clients)
				b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) { runBenchWorkload(b, f, clients, 128, 0, false) })
			}
		})
	}
}
