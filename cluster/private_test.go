package cluster

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

func TestPrivateBindingValidation(t *testing.T) {
	g := New("private", rpc.NewRegistry())
	fn := func(rpc.Request, *query, *reply) error { return nil }
	g.Register(chainService("S", fn), Access{})
	var missing *struct{}
	for name, action := range map[string]func(){
		"typed-nil": func() { RequireImplementation("C", missing) },
		"missing":   func() { RequireImplementation("C", nil) },
		"public":    func() { BindDependency(g, g.public, "S", "Dependency.C.Read", fn) },
		"unknown":   func() { BindDependency(g, rpc.NewRegistry(), "Other", "Dependency.C.Read", fn) },
		"empty":     func() { BindDependencyFor(g, rpc.NewRegistry(), nil, "Dependency.C.Read", fn) },
		"duplicate": func() { g.RegisterPrivate(chainService("S", fn), Access{}, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("invalid binding accepted")
				}
			}()
			action()
		})
	}
}

func TestCallbackScopeExpiresAndCannotBeTransferred(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reg := rpc.NewRegistry()
	g := New("private", reg)
	var calls atomic.Int32
	owner := func(r rpc.Request, q *query, out *reply) error {
		if r.Caller().PrincipalID != "end-user" || r.Method() != "S.Run" {
			return errors.New("wrong caller")
		}
		calls.Add(1)
		out.Text = "ok"
		return nil
	}
	g.Register(chainService("S", owner), Access{})
	g.Register(chainService("Other", owner), Access{})
	issued := make(chan string, 1)
	release := make(chan struct{})
	executor := func(r rpc.Request, q *query, out *reply) error {
		issued <- r.Value(scopeKey{}).(scope).token
		select {
		case <-release:
		case <-r.Done():
			return r.Err()
		}
		return CallDependency(r, "Dependency.C.Read", q, out)
	}
	cfg, dial := listener(t, t.Context(), func(bus *server.Server) *rpc.Registry {
		ctl := g.Control(bus, func(string, string) bool { return true })
		BindDependency(g, ctl, "S", "Dependency.C.Read", owner)
		BindDependency(g, ctl, "Other", "Dependency.C.Write", owner)
		return ctl
	})
	cfg.Credentials = []byte("first")
	first, err := NewWorker("private", 1, chainService("S", executor)).Connect(ctx, cfg, dial())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	cfg.Credentials = []byte("second")
	second, err := NewWorker("private", 1, chainService("Other", owner)).Connect(ctx, cfg, dial())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	c := chainClient(t, t.Context(), reg)
	done := make(chan error, 1)
	go func() { done <- c.Call(ctx, "S.Run", query{}, &reply{}) }()
	var token string
	select {
	case token = <-issued:
	case <-ctx.Done():
		t.Fatal("no token")
	}
	in := dependency[query]{Token: token}
	denied := func(err error) {
		t.Helper()
		if err == nil || err.Error() != "cluster: dependency denied" {
			t.Fatalf("unexpected response %v", err)
		}
	}
	denied(second.Call(ctx, "Dependency.C.Read", in, &reply{}))
	denied(first.Call(ctx, "Dependency.C.Write", in, &reply{}))
	denied(first.Call(ctx, "Dependency.C.Read", dependency[query]{Token: "unknown"}, &reply{}))
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waitIdle(t, g)
	denied(first.Call(ctx, "Dependency.C.Read", in, &reply{}))
	if calls.Load() != 1 {
		t.Fatal("private calls", calls.Load())
	}
}

func TestIncompatiblePrivateDependencySchema(t *testing.T) {
	fn := func(rpc.Request, *query, *reply) error { return nil }
	makeContract := func(wrong bool) rpc.Service {
		return rpc.ServiceFunc(func(reg *rpc.Registry) {
			if wrong {
				rpc.DescribeDependency[struct{ ID string }, reply](reg, "Dependency.C.Read")
			} else {
				rpc.DescribeDependency[struct{ ID int }, reply](reg, "Dependency.C.Read")
			}
			rpc.Bind(reg, "S.Run", fn)
		})
	}
	g := New("version", rpc.NewRegistry())
	g.Register(makeContract(false), Access{})
	cfg, dial := listener(t, t.Context(), func(bus *server.Server) *rpc.Registry {
		ctl := g.Control(bus, func(string, string) bool { return true })
		BindDependency(g, ctl, "S", "Dependency.C.Read", func(rpc.Request, *struct{ ID int }, *reply) error { return nil })
		if err := g.CheckBindings(ctl); err != nil {
			t.Fatal(err)
		}
		return ctl
	})
	cfg.Credentials = []byte("provider")
	if w, err := NewWorker("version", 1, makeContract(true)).Connect(t.Context(), cfg, dial()); err == nil {
		w.Close()
		t.Fatal("private schema mismatch accepted")
	}
	if len(g.Nodes()) != 0 {
		t.Fatal("incompatible node registered")
	}
}

func TestRequiredCallbackBeforeJoin(t *testing.T) {
	const method = "Dependency.C.Read"
	fn := func(rpc.Request, *query, *reply) error { return nil }
	svc := rpc.ServiceFunc(func(reg *rpc.Registry) {
		rpc.DescribeDependency[query, reply](reg, method)
		rpc.Bind(reg, "S.Run", fn)
	})
	for _, mode := range []string{"missing", "wrong_registry", "wrong_service", "wrong_dto", "ok"} {
		t.Run(mode, func(t *testing.T) {
			g := New("version", rpc.NewRegistry())
			g.Register(svc, Access{})
			g.Register(chainService("Other", fn), Access{})
			cfg, dial := listener(t, t.Context(), func(bus *server.Server) *rpc.Registry {
				reg := g.Control(bus, func(string, string) bool { return true })
				switch mode {
				case "wrong_registry":
					BindDependency(g, rpc.NewRegistry(), "S", method, fn)
				case "wrong_service":
					BindDependency(g, reg, "Other", method, fn)
				case "wrong_dto":
					BindDependency(g, reg, "S", method, func(rpc.Request, *reply, *reply) error { return nil })
				case "ok":
					BindDependencyFor(g, reg, []string{"S", "Other"}, method, fn)
				}
				if err := g.CheckBindings(reg); (err == nil) != (mode == "ok") {
					t.Fatalf("startup check: %v", err)
				}
				return reg
			})
			cfg.Credentials = []byte("provider")
			w, err := NewWorker("version", 1, svc).Connect(t.Context(), cfg, dial())
			if w != nil {
				defer w.Close()
			}
			if (err == nil) != (mode == "ok") || (len(g.Nodes()) == 1) != (mode == "ok") {
				t.Fatalf("unexpected admission %v, nodes %v", err, g.Nodes())
			}
		})
	}
}
