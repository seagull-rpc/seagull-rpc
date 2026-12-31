package rpcgen

import (
	"fmt"
	"go/token"
	"go/types"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/internal/genconfig"
)

// Only the service factory's public RPC boundary is visible here. The body
// of each method and any constructors it calls belong to the application.
type serviceRoot struct {
	typ       *types.Named
	callbacks []string
	deps      []factoryDependency
}

type boundary struct {
	iface *types.Named
	owner *types.Named
	roots []string
	deps  []factoryDependency
}

type factoryDependency struct {
	kind string
	name string
}

type assembly struct {
	service       *types.Package
	fset          *token.FileSet
	module        string
	roots         map[string]*serviceRoot
	adapters      map[string]*boundary
	markers       map[*types.Named]string
	nodes         map[string]nodeProfile
	profiles      []profileGraph
	closeFactory  bool
	nodeFlags     bool
	nodeServerKey bool
	nodeClient    bool
	nodeServer    bool
}

func newAssembly(pkg *types.Package, fset *token.FileSet, module string) *assembly {
	return &assembly{service: pkg, fset: fset, module: module, roots: map[string]*serviceRoot{}, adapters: map[string]*boundary{}}
}

func ownership(t *types.Named) bool {
	s, ok := t.Underlying().(*types.Struct)
	if !ok {
		return false
	}
	for f := range s.Fields() {
		if !f.Embedded() {
			continue
		}
		n := graphType(f.Type())
		if n != nil && n.Obj().Name() == "ServerOnly" && n.Obj().Pkg().Path() == cfg.Library+"/rpc" {
			return true
		}
	}
	return false
}

func (a *assembly) declaration(t *types.Named) string { return a.position(t.Obj().Pos()) }
func (a *assembly) position(at token.Pos) string {
	pos := a.fset.Position(at)
	path := pos.Filename
	if rel, err := filepath.Rel(cfg.moduleDir, path); err == nil && !strings.HasPrefix(rel, "..") {
		path = rel
	}
	return fmt.Sprintf("%s:%d", filepath.ToSlash(path), pos.Line)
}

func (a *assembly) factory() (*types.Named, error) {
	obj, ok := a.service.Scope().Lookup("Factory").(*types.TypeName)
	if !ok {
		return nil, fmt.Errorf("declare type Factory struct{} in %s and add a factory method for each RPC service", a.service.Path())
	}
	f, ok := types.Unalias(obj.Type()).(*types.Named)
	if !ok || obj.IsAlias() || f.TypeParams().Len() != 0 || f.Obj().Pkg() != a.service {
		return nil, fmt.Errorf("service.Factory must be a local non-generic struct")
	}
	if _, ok := f.Underlying().(*types.Struct); !ok {
		return nil, fmt.Errorf("service.Factory must be a struct")
	}
	return f, nil
}

// Factory methods are an explicit allow list. A helper with a method taking
// a contract DTO never becomes callable just because its type is exported.
func (a *assembly) inspectFactory() error {
	f, err := a.factory()
	if err != nil {
		return err
	}
	methods := map[string]*types.Func{}
	for n := 0; n < f.NumMethods(); n++ {
		m := f.Method(n)
		if !m.Exported() {
			continue
		}
		methods[m.Name()] = m
	}
	for _, name := range slices.Sorted(maps.Keys(methods)) {
		m := methods[name]
		sig := m.Signature()
		p, r := sig.Params(), sig.Results()
		if _, ok := types.Unalias(sig.Recv().Type()).(*types.Pointer); !ok {
			return fmt.Errorf("use a pointer receiver for service.Factory.%s", name)
		}
		switch name {
		case "Close":
			if p.Len() != 0 || r.Len() != 1 || !isError(r.At(0).Type()) {
				return fmt.Errorf("service.Factory.Close must be func() error")
			}
			a.closeFactory = true
			continue
		case "NodeServerKey":
			if p.Len() != 0 || r.Len() != 2 || types.Unalias(r.At(0).Type()).String() != "crypto/ed25519.PublicKey" || !isError(r.At(1).Type()) {
				return fmt.Errorf("service.Factory.NodeServerKey must be func() (ed25519.PublicKey, error)")
			}
			a.nodeServerKey = true
			continue
		case "NodeFlags":
			if p.Len() != 1 || p.At(0).Type().String() != "*flag.FlagSet" || r.Len() != 0 {
				return fmt.Errorf("service.Factory.NodeFlags must be func(*flag.FlagSet)")
			}
			a.nodeFlags = true
			continue
		case "NodeClient":
			if sig.Variadic() || p.Len() != 2 || !types.Identical(types.Unalias(p.At(0).Type()), types.Typ[types.String]) || !types.Identical(types.Unalias(p.At(1).Type()), types.Typ[types.String]) || r.Len() != 2 || types.Unalias(r.At(0).Type()).String() != cfg.Library+"/cluster/nodehost.ClientOptions" || !isError(r.At(1).Type()) {
				return fmt.Errorf("service.Factory.NodeClient must be func(string, string) (nodehost.ClientOptions, error)")
			}
			a.nodeClient = true
			continue
		case "NodeServer":
			if sig.Variadic() || p.Len() != 1 || types.Unalias(p.At(0).Type()).String() != "*net/http.ServeMux" || r.Len() != 2 || types.Unalias(r.At(0).Type()).String() != cfg.Library+"/cluster/nodehost.ServerOptions" || !isError(r.At(1).Type()) {
				return fmt.Errorf("service.Factory.NodeServer must be func(*http.ServeMux) (nodehost.ServerOptions, error)")
			}
			a.nodeServer = true
			continue
		}
		if sig.Variadic() || p.Len() < 1 || types.Unalias(p.At(0).Type()).String() != "context.Context" || r.Len() != 2 || !isError(r.At(1).Type()) {
			return fmt.Errorf("service.Factory.%s must take context.Context and return (*%s, error)", name, name)
		}
		ptr, ok := types.Unalias(r.At(0).Type()).(*types.Pointer)
		if !ok {
			return fmt.Errorf("service.Factory.%s must return a pointer and error", name)
		}
		impl := graphType(ptr.Elem())
		if impl == nil || !types.Identical(ptr.Elem(), impl) {
			return fmt.Errorf("service.Factory.%s must return a pointer to a named struct", name)
		}
		if _, ok := impl.Underlying().(*types.Struct); !ok {
			return fmt.Errorf("service.Factory.%s must return a concrete struct pointer", name)
		}
		obj, ok := a.service.Scope().Lookup(name).(*types.TypeName)
		if !ok || obj.IsAlias() {
			return fmt.Errorf("service.Factory.%s needs a matching service type or callback interface", name)
		}
		if it, ok := obj.Type().Underlying().(*types.Interface); ok {
			if obj.Type().(*types.Named).TypeParams().Len() != 0 || !it.IsMethodSet() || it.NumMethods() == 0 || !types.Implements(ptr, it) || !ownership(impl) {
				return fmt.Errorf("server callback Factory.%s(ctx) must return an implementation of %s embedding rpc.ServerOnly", name, name)
			}
			a.adapters[name] = &boundary{iface: obj.Type().(*types.Named), owner: impl}
			continue
		}
		if !types.Identical(obj.Type(), impl) {
			return fmt.Errorf("service.Factory.%s must return (*%s, error)", name, name)
		}
		if genconfig.ReservedService(name) {
			return fmt.Errorf("service %s conflicts with application API", name)
		}
		a.roots[name] = &serviceRoot{typ: impl}
	}
	used := make(map[string]bool)
	for _, name := range slices.Sorted(maps.Keys(a.roots)) {
		root := a.roots[name]
		p := methods[name].Signature().Params()
		seen := map[string]bool{}
		for i := 1; i < p.Len(); i++ {
			t := types.Unalias(p.At(i).Type())
			it, ok := t.(*types.Named)
			if ok && it.Obj().Pkg() != nil && it.Obj().Pkg().Path() == cfg.Library && (it.Obj().Name() == "Telemetry" || it.Obj().Name() == "Logger") {
				kind := it.Obj().Name()
				if p.At(i).Name() == "" || p.At(i).Name() == "_" || seen[kind] {
					return fmt.Errorf("Factory.%s must name each %s dependency exactly once", name, kind)
				}
				seen[kind] = true
				root.deps = append(root.deps, factoryDependency{kind: kind})
				continue
			}
			if !ok || it.Obj().Pkg() != a.service || a.adapters[it.Obj().Name()] == nil {
				return fmt.Errorf("Factory.%s parameter %s: only explicitly declared server callback interfaces or named telemetry and logger follow context.Context; construct application dependencies inside the factory", name, p.At(i).Name())
			}
			k := it.Obj().Name()
			if slices.Contains(root.callbacks, k) {
				return fmt.Errorf("duplicate server callback %s on %s", k, name)
			}
			root.callbacks = append(root.callbacks, k)
			root.deps = append(root.deps, factoryDependency{kind: "callback", name: k})
			used[k] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(a.adapters)) {
		p := methods[name].Signature().Params()
		seen := map[string]bool{}
		for i := 1; i < p.Len(); i++ {
			it, ok := types.Unalias(p.At(i).Type()).(*types.Named)
			if !ok || it.Obj().Pkg() == nil || it.Obj().Pkg().Path() != cfg.Library || (it.Obj().Name() != "Telemetry" && it.Obj().Name() != "Logger") {
				return fmt.Errorf("Factory.%s parameter %s: only named telemetry or logger may follow context.Context", name, p.At(i).Name())
			}
			kind := it.Obj().Name()
			if p.At(i).Name() == "" || p.At(i).Name() == "_" || seen[kind] {
				return fmt.Errorf("Factory.%s must name each %s dependency exactly once", name, kind)
			}
			seen[kind] = true
			a.adapters[name].deps = append(a.adapters[name].deps, factoryDependency{kind: kind})
		}
	}
	for _, name := range slices.Sorted(maps.Keys(a.adapters)) {
		if !used[name] {
			return fmt.Errorf("server callback Factory.%s has no service consumer", name)
		}
	}
	return nil
}
func isError(t types.Type) bool { return types.Identical(t, types.Universe.Lookup("error").Type()) }

func (a *assembly) prepare() error {
	if err := a.inspectFactory(); err != nil {
		return err
	}
	a.profiles = []profileGraph{}
	for _, profile := range slices.Sorted(maps.Keys(a.nodes)) {
		plan := profileGraph{Name: profile, Roots: a.nodes[profile].Services, Callbacks: []callbackInfo{}}
		for _, name := range plan.Roots {
			root := a.roots[name]
			if root == nil {
				return fmt.Errorf("node profile %q: missing service.Factory.%s method", profile, name)
			}
			if ownership(root.typ) {
				return fmt.Errorf("node profile %q: root service %s embeds rpc.ServerOnly at %s", profile, name, a.declaration(root.typ))
			}
			found := false
			for i := 0; i < root.typ.NumMethods(); i++ {
				if rpcCandidate(root.typ.Method(i)) {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("node profile %q: root service %s has no RPC methods", profile, name)
			}
			for _, cb := range root.callbacks {
				dep := a.adapters[cb]
				if !slices.Contains(dep.roots, name) {
					dep.roots = append(dep.roots, name)
					slices.Sort(dep.roots)
				}
				plan.Callbacks = append(plan.Callbacks, callbackInfo{Root: name, Dependency: cb, Declaration: a.declaration(dep.owner), Adapter: "Remote" + cb})
			}
		}
		a.profiles = append(a.profiles, plan)
	}
	if len(a.nodes) > 0 {
		return a.checkNodeFactory()
	}
	return nil
}

// A standalone node has no caller to supply a factory. Its entry point
// delegates that decision to the application, including profile defaults.
func (a *assembly) checkNodeFactory() error {
	if fn, ok := a.service.Scope().Lookup("NewFactory").(*types.Func); ok {
		sig := fn.Signature()
		factory := a.service.Scope().Lookup("Factory").Type()
		if !sig.Variadic() && sig.TypeParams().Len() == 0 &&
			sig.Params().Len() == 1 && types.Identical(sig.Params().At(0).Type(), types.Typ[types.String]) &&
			sig.Results().Len() == 1 && types.Identical(sig.Results().At(0).Type(), types.NewPointer(factory)) {
			return nil
		}
	}
	return fmt.Errorf("node profiles require func NewFactory(profile string) *Factory in %s", a.service.Path())
}
