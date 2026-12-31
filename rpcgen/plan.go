package rpcgen

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/constant"
	"go/types"
	"log"
	"reflect"
	"strings"

	"golang.org/x/tools/go/packages"

	"github.com/v-grabko1999/seagull-rpc/internal/roles"
)

type step struct {
	path     string
	copyFrom string
	method   *types.Func
}

// Arbitrary Go code can have side effects. Skip only empty bodies, a single return nil,
// and a constant successful check with no message.
func noOp(info *types.Info, decl *ast.FuncDecl) bool {
	if decl.Body == nil {
		return false
	}
	if len(decl.Body.List) == 0 {
		return true
	}
	if len(decl.Body.List) != 1 {
		return false
	}
	ret, ok := decl.Body.List[0].(*ast.ReturnStmt)
	if !ok {
		return false
	}
	switch len(ret.Results) {
	case 0:
		return decl.Type.Results == nil
	case 1:
		ident, ok := ret.Results[0].(*ast.Ident)
		return ok && info.Uses[ident] == types.Universe.Lookup("nil")
	case 2:
		a, b := info.Types[ret.Results[0]].Value, info.Types[ret.Results[1]].Value
		return decl.Name.Name == "Validate" && a != nil && b != nil && a.Kind() == constant.Bool && constant.BoolVal(a) && b.Kind() == constant.String && constant.StringVal(b) == ""
	}
	return false
}

type skipped map[*types.Func]bool

func stubs(pkgs []*packages.Package) skipped {
	skip := skipped{}
	for _, pkg := range pkgs {
		for _, file := range pkg.Syntax {
			for _, d := range file.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Recv == nil || !noOp(pkg.TypesInfo, fn) {
					continue
				}
				method := pkg.TypesInfo.Defs[fn.Name].(*types.Func)
				skip[method] = true
			}
		}
	}
	return skip
}

// Only exported data fields can contribute to the request. Embeddings are
// flattened by the codec. A repeated component must never overwrite input.
func hasInput(t *types.Named) bool {
	st := t.Underlying().(*types.Struct)
	for i := 0; i < st.NumFields(); i++ {
		f := st.Field(i)
		if f.Embedded() {
			n, ok := types.Unalias(f.Type()).(*types.Named)
			if !ok {
				return true
			}
			if _, ok := n.Underlying().(*types.Struct); !ok || hasInput(n) {
				return true
			}
		} else if f.Exported() {
			return true
		}
	}
	return false
}

func (skip skipped) own(n *types.Named, name string) *types.Func {
	for i := 0; i < n.NumMethods(); i++ {
		m := n.Method(i)
		if m.Name() == name && !skip[m] {
			return m
		}
	}
	return nil
}

// Validate the access declaration once per method. Unrelated middleware
// (e.g. tracing) cannot accidentally make a request protected.
func (skip skipped) access(n *types.Named, rpcPath, executor string) ([]string, error) {
	var allowed []string
	public, guarded := false, false
	var walk func(*types.Named) error
	walk = func(t *types.Named) error {
		st, ok := t.Underlying().(*types.Struct)
		if !ok {
			return fmt.Errorf("%s: expected a struct", t)
		}
		for i := 0; i < st.NumFields(); i++ {
			f := st.Field(i)
			if !f.Embedded() {
				continue
			}
			c, ok := types.Unalias(f.Type()).(*types.Named)
			if !ok {
				return fmt.Errorf("%s.%s: expected an embedded struct value", t, f.Name())
			}
			tag, hasRoles := reflect.StructTag(st.Tag(i)).Lookup("roles")
			if hasRoles && (c.String() != rpcPath+".Protected" || executor != "Server") {
				return fmt.Errorf("%s: roles are only allowed on rpc.Protected in server requests", t)
			}
			switch c.String() {
			case rpcPath + ".Public":
				public = true
			case rpcPath + ".Protected":
				if hasRoles {
					if allowed != nil {
						return fmt.Errorf("%s: specify roles only once per request", t)
					}
					var err error
					allowed, err = roles.Parse(tag)
					if err != nil {
						return fmt.Errorf("%s: %w", t, err)
					}
				} else if skip.own(t, "Middleware") == nil && skip.own(t, executor+"Middleware") == nil && (executor != "Server" || skip.own(t, "BeforeRoute") == nil) {
					return fmt.Errorf("%s: Protected without an access check on the %s side", t, executor)
				}
				guarded = true
			default:
				if err := walk(c); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(n); err != nil {
		return nil, err
	}
	if public == guarded {
		return nil, fmt.Errorf("%s: use rpc.Public or protect the request with rpc.Protected", n)
	}
	return allowed, nil
}

func validValidator(sig *types.Signature) bool {
	if sig.Params().Len() != 0 {
		return false
	}
	r := sig.Results()
	switch r.Len() {
	case 1:
		return types.Identical(r.At(0).Type(), types.Universe.Lookup("error").Type())
	case 2:
		return types.Identical(r.At(0).Type(), types.Typ[types.Bool]) && types.Identical(r.At(1).Type(), types.Typ[types.String])
	}
	return false
}

func (skip skipped) buildPlan(n *types.Named, side string) ([]step, error) {
	var phases [3][]step
	methods := [][]string{{"Prepare"}, {"Validate"}, {"Middleware", side + "Middleware"}}
	if side == "Admission" {
		methods = [][]string{nil, nil, {"BeforeRoute"}}
	}
	first := map[*types.Named]string{}
	var visit func(*types.Named, string) error
	visit = func(t *types.Named, path string) error {
		st, ok := t.Underlying().(*types.Struct)
		if !ok {
			return fmt.Errorf("%s: expected a struct", path)
		}
		for i := 0; i < st.NumFields(); i++ {
			f := st.Field(i)
			if !f.Embedded() {
				continue
			}
			c, ok := types.Unalias(f.Type()).(*types.Named)
			if !ok {
				return fmt.Errorf("%s.%s: expected an embedded struct value", path, f.Name())
			}
			if err := visit(c, path+"."+f.Name()); err != nil {
				return err
			}
		}
		prev := first[t]

		if prev == "" {
			first[t] = path
		}
		for phase, names := range methods {
			for _, name := range names {
				m := skip.own(t, name)
				if m == nil {
					continue
				}
				sig := m.Signature()
				if name == "BeforeRoute" {
					p, v := sig.Params(), sig.Results()
					if p.Len() < 1 || p.Len() > 2 || p.At(0).Type().String() != cfg.Library+"/rpc.Request" ||
						sig.Variadic() || v.Len() != 1 || !types.Identical(v.At(0).Type(), types.Universe.Lookup("error").Type()) {
						return fmt.Errorf("%s.BeforeRoute: expected (rpc.Request[, service]) error", path)
					}
				}
				if phase == 0 && (sig.Params().Len() != 0 || sig.Results().Len() != 0 || !strings.HasPrefix(sig.Recv().Type().String(), "*")) {
					return fmt.Errorf("%s.Prepare: expected a pointer receiver with no arguments or results", path)
				}
				if phase == 1 && !validValidator(sig) {
					return fmt.Errorf("%s.Validate: expected Validate() error or Validate() (bool, string)", path)
				}
				if prev != "" {
					if hasInput(t) {
						return fmt.Errorf("duplicate %s with request data: %s and %s", t, prev, path)
					}
					phases[phase] = append(phases[phase], step{path: path, copyFrom: prev})
					break
				}
				phases[phase] = append(phases[phase], step{path: path, method: m})
			}
		}
		return nil
	}
	if err := visit(n, "q"); err != nil {
		return nil, err
	}
	return append(append(phases[0], phases[1]...), phases[2]...), nil
}

func (skip skipped) plan(n *types.Named, side string) []step {
	steps, err := skip.buildPlan(n, side)
	if err != nil {
		log.Fatal(err)
	}
	return steps
}

func checkAdmissionService(steps []step, service types.Type) error {
	for _, s := range steps {
		if s.method == nil {
			continue
		}
		p := s.method.Signature().Params()
		if p.Len() == 2 && !types.AssignableTo(service, p.At(1).Type()) {
			return fmt.Errorf("%s.BeforeRoute expects %s, got %s", s.path, p.At(1).Type(), service)
		}
	}
	return nil
}

func emit(b *bytes.Buffer, steps []step) {
	for _, s := range steps {
		if s.copyFrom != "" {
			fmt.Fprintf(b, "%s = %s\n", s.path, s.copyFrom)
			continue
		}
		name := s.method.Name()
		if name == "Prepare" {
			fmt.Fprintf(b, "%s.Prepare()\n", s.path)
			continue
		}
		if name == "Validate" {
			if s.method.Signature().Results().Len() == 1 {
				fmt.Fprintf(b, "if err:=%s.Validate();err!=nil{return err}\n", s.path)
			} else {
				fmt.Fprintf(b, "if ok,msg:=%s.Validate(); !ok {return rpc.Invalid(%q,msg)}\n", s.path, strings.TrimPrefix(s.path, "q."))
			}
			continue
		}
		args := "r"
		if s.method.Signature().Params().Len() == 2 {
			args += ",s"
		}
		fmt.Fprintf(b, "if err:=%s.%s(%s);err!=nil{return err}\n", s.path, name, args)
	}
}

// The generator determines this mode. No client-supplied flag can override it.

func (mode Execution) route(key string, plan []step) string {
	if mode == Virtual && len(plan) > 0 {
		return "Virtual" + key
	}
	return key
}
