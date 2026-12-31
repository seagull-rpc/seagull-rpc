package rpcgen

import (
	"fmt"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"

	"golang.org/x/tools/go/packages"
)

// Collect direct package-scope declarations, then match exact named types
// on directly embedded fields. A dependency's membership never propagates
// to its consumers. No package initialization or service code runs here.
func (a *assembly) declaredNodes(p *packages.Package) error {
	a.markers = map[*types.Named]string{}
	a.nodes = map[string]nodeProfile{}
	uses := map[*ast.Ident]bool{}
	for id, obj := range p.TypesInfo.Uses {
		f, ok := obj.(*types.Func)
		if ok && f.Name() == "NewNode" && f.Pkg() != nil && f.Pkg().Path() == cfg.Library+"/rpc" && f.Signature().Recv() == nil {
			uses[id] = true
		}
	}
	for _, file := range p.Syntax {
		for _, decl := range file.Decls {
			group, ok := decl.(*ast.GenDecl)
			if !ok || group.Tok != token.VAR {
				continue
			}
			for _, spec := range group.Specs {
				for _, value := range spec.(*ast.ValueSpec).Values {
					call, ok := ast.Unparen(value).(*ast.CallExpr)
					if !ok {
						continue
					}
					index, ok := ast.Unparen(call.Fun).(*ast.IndexExpr)
					if !ok {
						continue
					}
					var id *ast.Ident
					switch fun := ast.Unparen(index.X).(type) {
					case *ast.SelectorExpr:
						id = fun.Sel
					case *ast.Ident:
						id = fun
					}
					if !uses[id] {
						continue
					}
					delete(uses, id)
					if err := a.declareNode(p.TypesInfo, id, call); err != nil {
						return fmt.Errorf("%s: %w", a.position(call.Pos()), err)
					}
				}
			}
		}
	}
	// Reject nested calls, discarded return values in init and aliases to
	// the function. Silently ignoring them would build an accidental monolith.
	var first token.Pos
	for id := range uses {
		if first == token.NoPos || id.Pos() < first {
			first = id.Pos()
		}
	}
	if first != token.NoPos {
		return fmt.Errorf("%s: use a direct package declaration: var _ = rpc.NewNode[Marker](\"profile\")", a.position(first))
	}
	if len(a.markers) == 0 {
		return nil
	}
	scope := p.Types.Scope()
	for _, name := range scope.Names() {
		obj, ok := scope.Lookup(name).(*types.TypeName)
		if !ok || obj.IsAlias() {
			continue
		}
		n := graphType(obj.Type())
		if n == nil {
			continue
		}
		s, ok := n.Underlying().(*types.Struct)
		if !ok {
			continue
		}
		for f := range s.Fields() {
			if !f.Embedded() {
				continue
			}
			m := graphType(f.Type())
			profile, registered := a.markers[m]
			if !registered {
				continue
			}
			if !types.Identical(types.Unalias(f.Type()), m) {
				return fmt.Errorf("%s: node profile %q: embed marker %s by value in %s", a.position(f.Pos()), profile, m.Obj().Name(), name)
			}
			if !obj.Exported() {
				return fmt.Errorf("%s: node profile %q: service %s must be exported", a.declaration(n), profile, name)
			}
			spec := a.nodes[profile]
			spec.Services = append(spec.Services, name)
			a.nodes[profile] = spec
		}
	}
	return validateProfiles(a.nodes)
}

func (a *assembly) declareNode(info *types.Info, id *ast.Ident, call *ast.CallExpr) error {
	instance, ok := info.Instances[id]
	if !ok || instance.TypeArgs.Len() != 1 || len(call.Args) != 1 {
		return fmt.Errorf("expected rpc.NewNode[Marker](\"profile\")")
	}
	m, ok := types.Unalias(instance.TypeArgs.At(0)).(*types.Named)
	if !ok || m.Obj().Pkg() == nil || m.Obj().Pkg().Path() == cfg.Library+"/rpc" || m.TypeParams().Len() != 0 {
		return fmt.Errorf("rpc.NewNode requires a distinct named marker, for example type AV struct{}")
	}
	s, ok := m.Underlying().(*types.Struct)
	if !ok || s.NumFields() != 0 || m.NumMethods() != 0 {
		return fmt.Errorf("node marker %s must be an empty struct without methods", m)
	}
	arg := info.Types[call.Args[0]].Value
	if arg == nil || arg.Kind() != constant.String {
		return fmt.Errorf("rpc.NewNode profile name must be a string constant")
	}
	name := constant.StringVal(arg)
	if prev, exists := a.markers[m]; exists {
		return fmt.Errorf("duplicate declaration of node marker %s for %q and %q", m, prev, name)
	}
	if _, exists := a.nodes[name]; exists {
		return fmt.Errorf("duplicate declaration of node profile %q", name)
	}
	a.markers[m] = name
	a.nodes[name] = nodeProfile{}
	return nil
}
