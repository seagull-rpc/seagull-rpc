package client

import (
	"encoding/json"
	"os"
	"runtime"
	"runtime/pprof"
	"syscall"
	"testing"
	"time"
)

func observeChat(b *testing.B) func() {
	dir := os.Getenv("CHAT_OBSERVE")
	if b.N != 500 || dir == "" {
		return func() {}
	}
	check := func(err error) {
		if err != nil {
			b.Fatal(err)
		}
	}
	create := func(name string) *os.File { f, err := os.Create(dir + "/" + name); check(err); return f }
	save := func(name string, buf []byte) { check(os.WriteFile(dir+"/"+name, buf, 0600)) }
	snapshot := func(stage string, profile string) {
		f := create(stage + "." + profile + ".pb.gz")
		check(pprof.Lookup(profile).WriteTo(f, 0))
		check(f.Close())
	}
	dat := func(stage string) {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		var r syscall.Rusage
		check(syscall.Getrusage(syscall.RUSAGE_SELF, &r))
		v := map[string]any{"ns": time.Now().UnixNano(), "cpu_ns": r.Utime.Nano() + r.Stime.Nano(), "gc": m.NumGC, "gcPause": m.PauseTotalNs, "gcCpuFraction": m.GCCPUFraction, "bytes": m.TotalAlloc, "mallocs": m.Mallocs, "heap": m.HeapAlloc, "goroutines": runtime.NumGoroutine(), "nvcsw": r.Nvcsw, "nivcsw": r.Nivcsw}
		raw, err := json.Marshal(v)
		check(err)
		save(stage+".json", raw)
		for _, name := range []string{"snmp", "dev"} {
			raw, err = os.ReadFile("/proc/net/" + name)
			check(err)
			save(stage+"."+name, raw)
		}
	}
	mode := os.Getenv("CHAT_PROFILE")
	var cpu *os.File
	if mode == "cpu" {
		runtime.GC()
		runtime.GC()
		snapshot("before", "allocs")
		cpu = create("active.cpu.pb.gz")
		check(pprof.StartCPUProfile(cpu))
	}
	if mode == "wait" {
		runtime.SetMutexProfileFraction(100)
		runtime.SetBlockProfileRate(1000000)
	}
	dat("before")
	return func() {
		dat("after")
		if cpu != nil {
			pprof.StopCPUProfile()
			check(cpu.Close())
			runtime.GC()
			runtime.GC()
			snapshot("after", "allocs")
		}
		if mode == "wait" {
			runtime.SetMutexProfileFraction(0)
			runtime.SetBlockProfileRate(0)
			snapshot("active", "mutex")
			snapshot("active", "block")
		}
	}
}
