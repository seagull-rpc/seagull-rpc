package cluster

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// The same test binary runs a worker on a separate Go scheduler. stdin and
// stdout only sample counters outside the timer. All calls use actual WS.
func TestBenchmarkWorkerProcess(t *testing.T) {
	if os.Getenv("SEAGULL_WORKLOAD_CHILD") != "1" {
		t.Skip("child of BenchmarkComputeProcesses")
	}
	url := os.Getenv("SEAGULL_WORKLOAD_URL")
	if !strings.HasPrefix(url, "ws://127.0.0.1:") && !strings.HasPrefix(url, "ws://[::1]:") {
		t.Fatal("loopback only")
	}
	key, err := hex.DecodeString(os.Getenv("SEAGULL_WORKLOAD_PUBLIC"))
	if err != nil || len(key) != ed25519.PublicKeySize {
		t.Fatal("missing test identity")
	}
	f := new(benchFixture)
	w := NewWorker("bench", 1024, f.service(true))
	cfg := client.Config{Credentials: []byte(os.Getenv("SEAGULL_WORKLOAD_ID"))}
	c, err := w.Connect(t.Context(), cfg, seagull.NewClient(seagull.ClientConfig{URL: url, Upgrade: "ws", KeyID: "test", SignPub: key}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var mem runtime.MemStats
	for scanner := bufio.NewScanner(os.Stdin); scanner.Scan(); {
		runtime.ReadMemStats(&mem)
		fmt.Println(f.remote.Load(), benchCPU(), mem.HeapAlloc, mem.TotalAlloc, mem.Mallocs, runtime.NumGoroutine())
	}
}

type processStats struct {
	calls, heap, allocated, mallocs uint64
	cpu                             int64
	goroutines                      int
}
type processProbe func(*testing.B) processStats

func (f *benchFixture) startProcesses(b *testing.B, g *Gateway, count int) {
	b.Helper()
	_, url, pub := listenerURL(b, b.Context(), func(bus *server.Server) *rpc.Registry {
		return g.Control(bus, func(id, name string) bool {
			return strings.HasPrefix(id, "bench-") && name == "Bench"
		})
	})
	exe, err := os.Executable()
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < count; i++ {
		// Limit the lifetime of a wedged child even if a pipe stops delivering.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
		b.Cleanup(cancel)
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestBenchmarkWorkerProcess$", "-test.timeout=20m")
		cmd.Env = append(os.Environ(), "GOMAXPROCS=1", "SEAGULL_WORKLOAD_CHILD=1", "SEAGULL_WORKLOAD_URL="+url,
			"SEAGULL_WORKLOAD_PUBLIC="+hex.EncodeToString(pub), fmt.Sprintf("SEAGULL_WORKLOAD_ID=bench-%d", i))
		in, err := cmd.StdinPipe()
		if err != nil {
			b.Fatal(err)
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			b.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() {
			in.Close()
			if err := cmd.Wait(); err != nil {
				b.Error(err)
			}
		})
		reader := bufio.NewReader(out)
		probe := func(b *testing.B) processStats {
			b.Helper()
			if _, err := fmt.Fprintln(in, "stats"); err != nil {
				b.Fatal(err)
			}
			var s processStats
			if _, err := fmt.Fscanln(reader, &s.calls, &s.cpu, &s.heap, &s.allocated, &s.mallocs, &s.goroutines); err != nil {
				b.Fatal("worker metrics", err)
			}
			return s
		}
		probe(b) // connect and join before the first timed call
		f.processes = append(f.processes, probe)
	}
}

func (f *benchFixture) snapshot(b *testing.B) (total processStats) {
	for _, probe := range f.processes {
		s := probe(b)
		total.calls += s.calls
		total.cpu += s.cpu
		total.heap += s.heap
		total.allocated += s.allocated
		total.mallocs += s.mallocs
		total.goroutines += s.goroutines
	}
	return
}
func (s processStats) report(b *testing.B, old processStats) {
	ops := float64(b.N)
	if old.cpu >= 0 && s.cpu >= old.cpu {
		b.ReportMetric(float64(s.cpu-old.cpu)/ops, "worker-cpu-ns/op")
	}
	b.ReportMetric(float64(s.allocated-old.allocated)/ops, "worker-B/op")
	b.ReportMetric(float64(s.mallocs-old.mallocs)/ops, "worker-allocs/op")
	b.ReportMetric(float64(s.heap), "worker-heap-B")
	b.ReportMetric(float64(s.goroutines), "worker-goroutines")
}

// Set GOMAXPROCS=2 for the client + server process. Every additional worker
// then brings one extra Go execution slot. No CPU affinity or host changes.
func BenchmarkComputeProcesses(b *testing.B) {
	if os.Getenv("SEAGULL_BENCH_PROCESSES") != "1" {
		b.Skip("set SEAGULL_BENCH_PROCESSES=1")
	}
	old := log.Writer()
	log.SetOutput(io.Discard)
	b.Cleanup(func() { log.SetOutput(old) })
	const clients = 16
	for _, n := range []int{0, 1, 2, 4} {
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			f := newBenchFixture(b, "process", n, clients, 1024)
			for _, work := range []int{0, 10000, 25000, 50000, 75000, 100000, 250000, 500000, 1000000, 2000000} {
				b.Run(fmt.Sprintf("cpu=%d", work), func(b *testing.B) { runBenchWorkload(b, f, clients, 0, work, false) })
			}
		})
	}
}
