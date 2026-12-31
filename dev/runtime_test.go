package dev

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

func getJSON(t *testing.T, endpoint string, out any) string {
	t.Helper()
	res, err := http.Get(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("read %s: %v %d", endpoint, err, res.StatusCode)
	}
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatalf("JSON %s: %v", endpoint, err)
	}
	return string(data)
}

func TestAdminIndependentLifecycle(t *testing.T) {
	app := httptest.NewServer(http.NotFoundHandler())
	defer app.Close()
	rt, err := Local(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if rt.URL() != "" || !telemetry.Enabled(rt.Context()) || inspect.From(rt.Context()) == nil {
		t.Fatal("Local must collect without listening")
	}
	blocked := app.Listener.Addr().(*net.TCPAddr).Port
	if err := rt.StartAdmin(blocked); err == nil || rt.URL() != "" || rt.Context().Err() != nil {
		t.Fatal("bind collision silenced or stopped telemetry")
	}
	if rt.StartAdmin(-1) == nil || rt.StartAdmin(65536) == nil {
		t.Fatal("invalid port accepted")
	}
	log := telemetry.FromContext(rt.Context()).Logger("Inbox")
	log.InfoContext(rt.Context(), "Before startup")
	port := 0
	for n := range 3 {
		if err := rt.StartAdmin(port); err != nil {
			t.Fatal(err)
		}
		addr := rt.URL()
		parsed, err := url.Parse(addr)
		if err != nil || parsed.Hostname() != "127.0.0.1" || addr == app.URL {
			t.Fatalf("admin addr %q", addr)
		}
		port, err = strconv.Atoi(parsed.Port())
		if err != nil || port == 0 {
			t.Fatal("no reserved port")
		}
		if err = rt.StartAdmin(0); err == nil || rt.URL() != addr {
			t.Fatal("duplicate listener")
		}
		var logs []logEntry
		getJSON(t, addr+"/api/logs", &logs)
		if len(logs) != n+1 {
			t.Fatalf("lost local history: %d", len(logs))
		}
		if err = rt.StopAdmin(t.Context()); err != nil {
			t.Fatal(err)
		}
		if rt.URL() != "" || rt.Context().Err() != nil || rt.StopAdmin(t.Context()) != nil {
			t.Fatal("unexpected state after StopAdmin")
		}
		if c, err := net.DialTimeout("tcp4", parsed.Host, time.Second); err == nil {
			c.Close()
			t.Fatal("admin still listening")
		}
		res, err := http.Get(app.URL + "/api/logs")
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusNotFound {
			t.Fatal("admin route on application listener")
		}
		log.InfoContext(rt.Context(), "Between runs")
	}
	for range 12 {
		if err := rt.StartAdmin(port); err != nil {
			t.Fatal(err)
		}
		if err := rt.StopAdmin(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.Close(); err != nil || !errors.Is(rt.StartAdmin(0), context.Canceled) {
		t.Fatalf("runtime reopened: %v", err)
	}
}

func TestAdminConcurrentToggleAndClose(t *testing.T) {
	rt, err := Local(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			for range 8 {
				_ = rt.StartAdmin(0)
				_ = rt.URL()
				_ = rt.StopAdmin(context.Background())
			}
		})
	}
	wg.Go(func() { _ = rt.Close() })
	wg.Wait()
	if rt.URL() != "" || rt.Context().Err() == nil {
		t.Fatal("listener survived Close")
	}
}

func TestTelemetryFlags(t *testing.T) {
	for _, tc := range []struct {
		args                    string
		enabled, panel, invalid bool
	}{
		{"", false, false, false}, {"-dev -dev-port=0", true, true, false}, {"-telemetry=local", true, false, false},
		{"-telemetry=off", false, false, false}, {"-telemetry=otlp -dev", false, false, true},
		{"-telemetry=off -dev", false, false, true}, {"-telemetry=otlp", false, false, true},
		{"-telemetry=other", false, false, true}, {"-otlp-endpoint=http://127.0.0.1", false, false, true},
		{"-dev -dev-sample=NaN", false, false, true}, {"-telemetry=local -dev-sample=1.2", false, false, true},
	} {
		t.Run(tc.args, func(t *testing.T) {
			fs := flag.NewFlagSet("seagull", flag.ContinueOnError)
			f := Bind(fs)
			if err := fs.Parse(strings.Fields(tc.args)); err != nil {
				t.Fatal(err)
			}
			rt, err := f.Start(t.Context())
			if (err != nil) != tc.invalid {
				t.Fatalf("err=%v", err)
			}
			if err != nil {
				return
			}
			defer rt.Close()
			if telemetry.Enabled(rt.Context()) != tc.enabled || (rt.URL() != "") != tc.panel {
				t.Fatalf("flags enabled=%v panel=%q", telemetry.Enabled(rt.Context()), rt.URL())
			}
			if !tc.enabled && rt.StartAdmin(0) == nil {
				t.Fatal("admin enabled for off")
			}
		})
	}
}

func TestDistributedSignals(t *testing.T) {
	// Explicit cleanup order ensures that the receiver stays live while the
	// separate worker flushes all three SDK providers.
	viewer, err := Start(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer viewer.Close()
	for _, suffix := range []string{"", "/v1/traces"} {
		worker, err := Export(t.Context(), viewer.URL()+suffix)
		if err != nil {
			t.Fatal(err)
		}
		if worker.StartAdmin(0) == nil || worker.URL() != "" || worker.store != nil || inspect.From(worker.Context()) != nil {
			t.Fatal("external mode opened local data store")
		}
		testHTTP := httptest.NewRecorder()
		worker.Receiver().ServeHTTP(testHTTP, httptest.NewRequest("POST", "/v1/logs", nil))
		if testHTTP.Code != 404 {
			t.Fatal("unexpected receiver on external exporter")
		}
		ctx := observe.Identify(observe.Side(worker.Context(), observe.Worker), observe.Identity{Session: "secret-session-id", User: "acct-27", Role: "operator", Method: "Chat.Send", Transport: "quic", Node: "n1"})
		tele := worker.Telemetry("Chat")
		ctx, sp := tele.Start(ctx, "store.append", slog.String("table", "chat"), slog.String("token", "forbidden"))
		tele.Record(ctx, telemetry.Measurement{Name: "commit", Transport: "quic", Duration: time.Millisecond, InputBytes: 150, OutputBytes: 80})
		tele.Counter("messages.sent").Add(ctx, 3)
		worker.Logger("Chat").WarnContext(ctx, "Diagnostics test", "retries", 2, "password", "forbidden", "cookie", "forbidden", "body", "forbidden", "error", errors.New("forbidden"))
		sp.Error(errors.New("forbidden"))
		sp.End()
		if err = worker.Close(); err != nil {
			t.Fatal(err)
		}
		if len(worker.Metrics()) != 0 || len(worker.logs.recent()) != 0 || len(worker.counters.snapshot()) != 0 {
			t.Fatal("exported data retained locally")
		}
	}
	var logs []logEntry
	raw := getJSON(t, viewer.URL()+"/api/logs", &logs)
	if len(logs) != 2 {
		t.Fatalf("log count %d", len(logs))
	}
	for _, r := range logs {
		if r.TraceID == "" || r.SpanID == "" || r.Service != "Chat" || r.Side != "node" || r.SessionID != inspect.SessionRef("secret-session-id") || r.UserID != "acct-27" || r.Role != "operator" || r.Method != "Chat.Send" || r.Node != "n1" || r.Level != "WARN" || r.Attributes["retries"] != "2" {
			t.Fatalf("log %+v", r)
		}
		var d detail
		raw += getJSON(t, viewer.URL()+"/api/traces/"+r.TraceID, &d)
		if len(d.Spans) != 1 || d.Spans[0].ID != r.SpanID || d.Spans[0].Attributes["table"] != "chat" || d.Summary.SessionID != r.SessionID || d.Summary.Errors != 1 {
			t.Fatalf("trace %+v", d)
		}
	}
	if strings.Contains(raw, "forbidden") || strings.Contains(raw, "secret-session-id") {
		t.Fatal("private values exposed")
	}
	var rows []Stage
	getJSON(t, viewer.URL()+"/api/stages", &rows)
	if len(rows) != 1 || rows[0].Stage != "commit" || rows[0].Count != 2 || rows[0].TotalNS != 2e6 || rows[0].P95UpperNS != 1e6 || rows[0].InputBytes != 300 || rows[0].OutputBytes != 160 {
		t.Fatalf("remote totals %+v", rows)
	}
	var counters []counterValue
	getJSON(t, viewer.URL()+"/api/metrics", &counters)
	if len(counters) != 1 || counters[0] != (counterValue{"Chat", "messages.sent", 6}) {
		t.Fatalf("counters %+v", counters)
	}
	viewer.ResetMetrics()
	if len(viewer.Metrics()) != 0 || len(viewer.counters.snapshot()) != 0 {
		t.Fatal("failed reset")
	}
}

func TestOriginRetainsOnlyTrace(t *testing.T) {
	type private struct{}
	rt, err := Local(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	inst := rt.Telemetry("Inbox")
	src, cancel := context.WithCancel(context.WithValue(rt.Context(), private{}, true))
	ctx, sp := inst.Start(src, "Inbox.Take")
	capture := inst.Capture(ctx)
	sc := trace.SpanContextFromContext(ctx)
	sp.End()
	cancel()
	if capture == nil {
		t.Fatal("no origin")
	}
	dst := capture(rt.Context())
	if dst.Value(private{}) != nil || dst.Err() != nil || !trace.SpanContextFromContext(dst).Equal(sc) {
		t.Fatal("origin leaked request values or lost trace")
	}
	if inst.Capture(rt.Context()) != nil {
		t.Fatal("origin created without span")
	}
}
