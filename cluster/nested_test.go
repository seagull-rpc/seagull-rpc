package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type chainHandler func(rpc.Request, *query, *reply) error

// Exercise the same bind/dispatch/callback primitives as generated adapters.
// Every boundary uses a live, authenticated WS. No in-memory transport.
func chainService(name string, fn chainHandler) rpc.Service {
	return rpc.ServiceFunc(func(reg *rpc.Registry) { rpc.Bind(reg, name+".Run", fn) })
}
func routedCall(p *Route, name string, local chainHandler) chainHandler {
	return func(r rpc.Request, q *query, a *reply) error {
		return p.Invoke(r, name+".Run", q, a, func(child rpc.Request) error { return local(child, q, a) })
	}
}
func chainWorker(t testing.TB, ctx context.Context, g *Gateway, bind func(*rpc.Registry), specs ...*Worker) {
	t.Helper()
	cfg, dial := listener(t, ctx, func(bus *server.Server) *rpc.Registry {
		reg := g.Control(bus, func(id, service string) bool { return strings.HasPrefix(id, "node-") })
		bind(reg)
		return reg
	})
	for i, w := range specs {
		cfg.Credentials = []byte(fmt.Sprintf("node-%d", i))
		c, err := w.Connect(ctx, cfg, dial())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
	}
}
func chainClient(t testing.TB, ctx context.Context, reg *rpc.Registry) *client.Client {
	t.Helper()
	cfg, dial := listener(t, ctx, func(*server.Server) *rpc.Registry { return reg })
	cfg.Credentials = []byte("end-user")
	c, err := client.New(dial())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.Start(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	return c
}

func waitIdle(t testing.TB, g *Gateway) {
	t.Helper()
	deadline, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		g.mu.Lock()
		ok := len(g.pending) == 0
		for _, w := range g.workers {
			ok = ok && w.busy == 0
		}
		g.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-deadline.Done():
			t.Fatalf("capacity not released: %+v", g.Nodes())
		case <-tick.C:
		}
	}
}

func newChain(t testing.TB, providers []string) (*Gateway, *client.Client) {
	t.Helper()
	reg := rpc.NewRegistry()
	g := New("nested", reg)
	var callB, callC chainHandler
	handler := func(name string, remote bool) chainHandler {
		return func(r rpc.Request, q *query, a *reply) error {
			if r.Caller().PrincipalID != "end-user" {
				return errors.New("lost principal")
			}
			var err error
			switch name {
			case "A", "D":
				if remote {
					err = CallDependency(r, "Dependency.B.Run", q, a)
				} else {
					err = callB(r, q, a)
				}
			case "B":
				if remote {
					err = CallDependency(r, "Dependency.C.Run", q, a)
				} else {
					err = callC(r, q, a)
				}
			case "C":
				if q.Action == "reject" {
					return &rpc.Error{Code: 409, Msg: "inner rejection"}
				}
			}
			if err != nil {
				return err
			}
			step := name
			if !remote {
				step = strings.ToLower(name)
			}
			a.Text = step + a.Text
			return nil
		}
	}
	b, c := handler("B", false), handler("C", false)
	callC = routedCall(g.RegisterPrivate(chainService("C", c), Access{}, nil), "C", c)
	callB = routedCall(g.RegisterPrivate(chainService("B", b), Access{}, nil), "B", b)
	for _, name := range []string{"A", "D"} {
		g.Register(chainService(name, handler(name, false)), Access{})
	}
	var workers []*Worker
	for _, services := range providers {
		var svcs []rpc.Service
		for _, id := range services {
			name := string(id)
			svcs = append(svcs, chainService(name, handler(name, true)))
			if name == "A" {
				svcs = append(svcs, chainService("D", handler("D", true)))
			}
		}
		workers = append(workers, NewWorker("nested", 1, svcs...))
	}
	chainWorker(t, t.Context(), g, func(control *rpc.Registry) {
		BindDependencyFor(g, control, []string{"A", "D"}, "Dependency.B.Run", callB)
		BindDependency(g, control, "B", "Dependency.C.Run", callC)
	}, workers...)
	conn := chainClient(t, t.Context(), reg)
	return g, conn
}

func TestNestedPlacement(t *testing.T) {
	for _, tc := range []struct {
		label   string
		workers []string
		want    string
	}{
		{"none", nil, "abc"},
		{"only-B", []string{"B"}, "aBc"},
		{"mixed", []string{"A", "C"}, "AbC"},
		{"separate", []string{"A", "B", "C"}, "ABC"},
		{"capacity-one", []string{"ABC"}, "Abc"},
		{"busy-child", []string{"A", "BC"}, "ABc"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			g, conn := newChain(t, tc.workers)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			for _, method := range []string{"A.Run", "D.Run"} {
				var out reply
				expected := tc.want
				if method == "D.Run" {
					expected = strings.NewReplacer("A", "D", "a", "d").Replace(expected)
				}
				if err := conn.Call(ctx, method, query{}, &out); err != nil || out.Text != expected {
					t.Fatalf("%s→%q want %q, %v", method, out.Text, expected, err)
				}
				waitIdle(t, g)
			}
			var denied *rpc.Error
			if err := conn.Call(ctx, "A.Run", query{"reject"}, &reply{}); !errors.As(err, &denied) || denied.Code != 409 {
				t.Fatalf("nested error: %v", err)
			}
			waitIdle(t, g)
			for _, name := range []string{"B.Run", "C.Run", "Dependency.C.Run"} {
				if err := conn.Call(ctx, name, query{}, &reply{}); err == nil {
					t.Fatalf("exposed private service %s", name)
				}
			}
		})
	}
}

// Two unrelated requests can form a wait cycle even without a recursive
// service graph. Each worker hosts the other request's dependency.
func TestOppositeDependenciesAtCapacity(t *testing.T) {
	reg := rpc.NewRegistry()
	g := New("opposite", reg)
	rendezvous := func() func(rpc.Request) error {
		var arrivals atomic.Int32
		both := make(chan struct{})
		return func(r rpc.Request) error {
			if arrivals.Add(1) == 2 {
				close(both)
			}
			select {
			case <-both:
				return nil
			case <-r.Done():
				return r.Err()
			}
		}
	}
	// Hold both reservations until both callbacks reach the local path.
	reserved, local := rendezvous(), rendezvous()
	unexpected := func(rpc.Request, *query, *reply) error {
		return errors.New("unexpected executor")
	}
	parent := func(child string) chainHandler {
		return func(r rpc.Request, q *query, a *reply) error {
			if err := reserved(r); err != nil {
				return err
			}
			return CallDependency(r, "Dependency."+child+".Run", q, a)
		}
	}
	leaf := func(name string) chainHandler {
		fn := func(r rpc.Request, q *query, a *reply) error {
			a.Text = name
			return local(r)
		}
		return routedCall(g.RegisterPrivate(chainService(name, fn), Access{}, nil), name, fn)
	}
	g.Register(chainService("A", unexpected), Access{})
	g.Register(chainService("B", unexpected), Access{})
	left, right := leaf("Left"), leaf("Right")
	chainWorker(t, t.Context(), g, func(control *rpc.Registry) {
		BindDependency(g, control, "A", "Dependency.Right.Run", right)
		BindDependency(g, control, "B", "Dependency.Left.Run", left)
	},
		NewWorker("opposite", 1, chainService("A", parent("Right")), chainService("Left", unexpected)),
		NewWorker("opposite", 1, chainService("B", parent("Left")), chainService("Right", unexpected)),
	)

	c := chainClient(t, t.Context(), reg)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for service, want := range map[string]string{"A": "Right", "B": "Left"} {
		go func() {
			var out reply
			err := c.Call(ctx, service+".Run", query{}, &out)
			if err == nil && out.Text != want {
				err = fmt.Errorf("%s received %q, want %q", service, out.Text, want)
			}
			results <- err
		}()
	}
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Fatalf("workers waiting for each other: %+v", g.Nodes())
		}
	}
	waitIdle(t, g)
	nodes := g.Nodes()
	if a, b := nodes["node-0"], nodes["node-1"]; a.Calls != 1 || b.Calls != 1 ||
		a.CallsByService["A"] != 1 || b.CallsByService["B"] != 1 {
		t.Fatal(nodes)
	}
}

func TestCycleSurvivesWorkerCallback(t *testing.T) {
	reg := rpc.NewRegistry()
	g := New("cycle", reg)
	var recur chainHandler
	cycle := func(r rpc.Request, q *query, a *reply) error { return recur(r, q, a) }
	route := g.RegisterPrivate(chainService("Inner", cycle), Access{}, nil)
	recur = routedCall(route, "Inner", cycle)
	g.Register(chainService("Outer", cycle), Access{})
	chainWorker(t, t.Context(), g, func(control *rpc.Registry) {
		BindDependency(g, control, "Inner", "Dependency.Inner.Run", cycle)
	}, NewWorker("cycle", 1, chainService("Inner", func(r rpc.Request, q *query, a *reply) error {
		return CallDependency(r, "Dependency.Inner.Run", q, a)
	})))
	conn := chainClient(t, t.Context(), reg)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := conn.Call(ctx, "Outer.Run", query{}, &reply{}); err == nil || !strings.Contains(err.Error(), ErrDependencyCycle.Error()) {
		t.Fatal(err)
	}
	waitIdle(t, g)
	if g.Nodes()["node-0"].Calls != 1 {
		t.Fatal("recursive dispatch")
	}
}

func TestPrivateDepthAndDerivedContext(t *testing.T) {
	g := New("depth", rpc.NewRegistry())
	var visit chainHandler
	visit = func(r rpc.Request, q *query, a *reply) error {
		name := "Step" + fmt.Sprint(a.Count)
		a.Count++
		route := g.RegisterPrivate(chainService(name, visit), Access{}, nil)
		ctx, cancel := context.WithCancel(r)
		defer cancel()
		return route.Invoke(rpc.RequestFromContext(ctx), name+".Run", q, a, func(child rpc.Request) error {
			if child.Session != r.Session {
				return errors.New("lost owner in derived context")
			}
			return visit(child, q, a)
		})
	}
	var out reply
	err := visit(rpc.Request{Context: t.Context(), Session: &rpc.Session{}}, &query{}, &out)
	if !errors.Is(err, ErrDependencyDepth) || out.Count != MaxDependencyDepth+1 {
		t.Fatal(out, err)
	}
}

func TestCancellationAcrossWorkerAndCallback(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%v", batch), func(t *testing.T) {
			reg := rpc.NewRegistry()
			g := New("cancel", reg)
			var admissions, executions atomic.Int32
			svc := func(worker bool) rpc.Service {
				return rpc.ServiceFunc(func(reg *rpc.Registry) {
					rpc.BeforeRoute(reg, "Task.Run", func(r rpc.Request, q *query) error {
						admissions.Add(1)
						if worker {
							return errors.New("admission repeated on worker")
						}
						if q.Action == "deny" {
							return errors.New("denied")
						}
						return nil
					})
					rpc.Bind(reg, "Task.Run", func(r rpc.Request, q *query, a *reply) error {
						if !worker {
							return errors.New("replayed locally")
						}
						executions.Add(1)
						ctx, cancel := context.WithTimeout(r, 2*time.Second)
						defer cancel()
						return CallDependency(ctx, "Dependency.Data.Wait", q, a)
					})
				})
			}
			g.Register(svc(false), Access{})
			started := make(chan time.Duration, 1)
			stopped := make(chan error, 1)
			chainWorker(t, t.Context(), g, func(control *rpc.Registry) {
				BindDependency(g, control, "Task", "Dependency.Data.Wait", func(r rpc.Request, q *query, a *reply) error {
					deadline, _ := r.Deadline()
					started <- time.Until(deadline)
					<-r.Done()
					stopped <- r.Err()
					return r.Err()
				})
			}, NewWorker("cancel", 1, svc(true)))
			c := chainClient(t, t.Context(), reg)
			if err := c.Call(t.Context(), "Task.Run", query{"deny"}, &reply{}); err == nil || g.Nodes()["node-0"].Calls != 0 {
				t.Fatal(err, g.Nodes())
			}
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() {
				if batch {
					_, err := c.CallBatch(ctx, []rpc.BatchCall{{Method: "Task.Run", Args: query{}}})
					result <- err
					return
				}
				result <- c.Call(ctx, "Task.Run", query{}, &reply{})
			}()
			select {
			case d := <-started:
				if d <= 0 || d > 2100*time.Millisecond {
					t.Fatalf("nested deadline %v", d)
				}
			case <-ctx.Done():
				t.Fatal("no callback")
			}
			cancel()
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Fatalf("caller: %v", err)
			}
			select {
			case err := <-stopped:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("cancellation did not reach the owner")
			}
			waitIdle(t, g)
			if admissions.Load() != 2 || executions.Load() != 1 {
				t.Fatal("duplicate guard/handler", admissions.Load(), executions.Load())
			}
		})
	}
}
