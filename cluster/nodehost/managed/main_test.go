package managed

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	nodeseagull "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type nodeFactory struct {
	profile  string
	label    string
	closes   int
	closeErr error
}

func (f *nodeFactory) NodeFlags(fs *flag.FlagSet) {
	fs.StringVar(&f.label, "label", f.profile+"-worker", "test label")
}

func (f *nodeFactory) Close() error {
	f.closes++
	return f.closeErr
}

func TestNodeMainFactoryOwnership(t *testing.T) {
	dir := t.TempDir()
	issuer, err := nodeseagull.Open(filepath.Join(dir, "authority"), nodehost.Profiles{"chat": {"Chat"}, "other": {"Other"}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "chat.json")
	if err := issuer.Issue("chat", "first", path); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other.json")
	if err := issuer.Issue("other", "second", other); err != nil {
		t.Fatal(err)
	}
	openErr := errors.New("service failed")
	closeErr := errors.New("release failed")
	for _, tc := range []struct {
		name     string
		args     []string
		build    bool
		openErr  error
		closeErr error
		want     string
	}{
		{name: "help", args: []string{"-help"}},
		{name: "capacity", args: []string{"-capacity=0"}, closeErr: closeErr, want: "capacity"},
		{name: "unexpected argument", args: []string{"one"}, want: "argument"},
		{name: "missing credential", args: []string{"-config", filepath.Join(dir, "missing.json")}, want: "missing.json"},
		{name: "profile", args: []string{"-config", other}, want: "credential"},
		{name: "address", args: []string{"-config", path, "-server", "ftp://localhost"}, want: "expected HTTP"},
		{name: "telemetry mode", args: []string{"-config", path, "-telemetry", "invalid"}, want: "telemetry"},
		{name: "endpoint without otlp", args: []string{"-config", path, "-otlp-endpoint", "http://127.0.0.1"}, want: "-otlp-endpoint"},
		{name: "builder rollback", args: []string{"-config", path}, build: true, openErr: openErr, closeErr: closeErr, want: "service failed"},
		{name: "interrupt", args: []string{"-config", path}, build: true},
		{name: "shutdown failure", args: []string{"-config", path}, build: true, closeErr: closeErr, want: "release failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			builds := 0
			f := &nodeFactory{profile: "chat", closeErr: tc.closeErr}
			build := func(_ context.Context) ([]rpc.Service, func() error, error) {
				builds++
				if f.label != "chat-worker" {
					t.Fatal("builder did not receive the initialized application factory")
				}
				if tc.openErr != nil {
					return nil, nil, errors.Join(tc.openErr, f.Close())
				}
				cancel()
				return []rpc.Service{service("Chat")}, f.Close, nil
			}
			err := run(ctx, "v1", "chat", tc.args, &nodehost.Plan{Build: build, Close: f.Close, Flags: f.NodeFlags, Client: nodeseagull.ManagedClient(nil)})
			if f.closes != 1 || (builds == 1) != tc.build || builds > 1 {
				t.Fatalf("builds=%d factory=%+v", builds, f)
			}
			if (tc.want == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, expected %q", err, tc.want)
			}
			if tc.openErr != nil && !errors.Is(err, tc.openErr) || tc.closeErr != nil && !errors.Is(err, tc.closeErr) {
				t.Fatalf("lost error: %v", err)
			}
		})
	}
}

func TestNodeMainRejectsNilFactory(t *testing.T) {
	err := run(t.Context(), "v1", "chat", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "NewFactory") {
		t.Fatal(err)
	}
}

func TestNodeClientHookErrorClosesFactory(t *testing.T) {
	issuer, err := nodeseagull.Open(filepath.Join(t.TempDir(), "authority"), nodehost.Profiles{"chat": {"Chat"}})
	if err != nil {
		t.Fatal(err)
	}
	credential := filepath.Join(t.TempDir(), "node.json")
	if err := issuer.Issue("chat", "worker", credential); err != nil {
		t.Fatal(err)
	}
	want, closeErr := errors.New("client options"), errors.New("close factory")
	closed, built := 0, false
	plan := &nodehost.Plan{
		Close:  func() error { closed++; return closeErr },
		Client: func(string, string, []byte) (nodehost.ClientOptions, error) { return nodehost.ClientOptions{}, want },
		Build: func(context.Context) ([]rpc.Service, func() error, error) {
			built = true
			return nil, nil, nil
		},
	}
	err = run(t.Context(), "v1", "chat", []string{"-config", credential}, plan)
	if !errors.Is(err, want) || !errors.Is(err, closeErr) || closed != 1 || built {
		t.Fatalf("err=%v closed=%d built=%t", err, closed, built)
	}
}

func TestNodeClientHookRequiresMatchingCredential(t *testing.T) {
	issuer, err := nodeseagull.Open(filepath.Join(t.TempDir(), "authority"), nodehost.Profiles{"other": {"Other"}})
	if err != nil {
		t.Fatal(err)
	}
	credential := filepath.Join(t.TempDir(), "node.json")
	if err := issuer.Issue("other", "worker", credential); err != nil {
		t.Fatal(err)
	}
	called := false
	err = run(t.Context(), "v1", "chat", []string{"-config", credential}, &nodehost.Plan{
		Client: func(string, string, []byte) (nodehost.ClientOptions, error) {
			called = true
			return nodehost.ClientOptions{}, nil
		},
	})
	if err == nil || called {
		t.Fatalf("mismatched profile reached hook: err=%v called=%t", err, called)
	}
}

func TestNodeOTLPTelemetryUsesRemoteCollector(t *testing.T) {
	issuer, err := nodeseagull.Open(filepath.Join(t.TempDir(), "authority"), nodehost.Profiles{"chat": {"Chat"}})
	if err != nil {
		t.Fatal(err)
	}
	credential := filepath.Join(t.TempDir(), "node.json")
	if err := issuer.Issue("chat", "worker", credential); err != nil {
		t.Fatal(err)
	}
	paths := make(chan string, 8)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case paths <- r.URL.Path:
		default:
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	plan := &nodehost.Plan{Client: nodeseagull.ManagedClient(nil), Build: func(ctx context.Context) ([]rpc.Service, func() error, error) {
		if !telemetry.Enabled(ctx) {
			t.Error("node builder did not receive telemetry context")
		}
		provider := telemetry.FromContext(ctx)
		instrument := provider.Telemetry("Chat")
		_, span := instrument.Start(ctx, "test")
		span.End()
		instrument.Counter("requests").Add(ctx, 1)
		provider.Logger("Chat").InfoContext(ctx, "synthetic test")
		cancel()
		return []rpc.Service{service("Chat")}, func() error { return nil }, nil
	}}
	err = run(ctx, "v1", "chat", []string{"-config", credential, "-telemetry", "otlp", "-otlp-endpoint", collector.URL + "/v1/traces"}, plan)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"/v1/traces": true, "/v1/logs": true, "/v1/metrics": true}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for len(want) != 0 {
		select {
		case path := <-paths:
			delete(want, path)
		case <-timer.C:
			t.Fatalf("node did not export OTLP signals: %v", want)
		}
	}
}

func service(name string) rpc.Service {
	return rpc.ServiceFunc(func(reg *rpc.Registry) {
		rpc.Bind(reg, name+".Echo", func(_ rpc.Request, in *struct{ Text string }, out *struct{ Text string }) error {
			out.Text = in.Text
			return nil
		})
	})
}
