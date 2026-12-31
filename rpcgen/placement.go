package rpcgen

import (
	"fmt"
	"go/types"
)

// Accept value DTOs only, including nested fields. Looking at the outer
// parameter name alone misses transactions, handles and callbacks in structs.
func checkWireType(t types.Type, path map[types.Type]bool) error {
	t = types.Unalias(t)
	if path[t] {
		return fmt.Errorf("recursive wire type %s", t)
	}
	path[t] = true
	defer delete(path, t)
	if n, ok := t.(*types.Named); ok {
		obj := n.Obj()
		if !obj.Exported() || obj.Pkg() == nil || (obj.Pkg().Path() != cfg.contractImport && obj.Pkg().Path() != cfg.serviceImport) {
			return fmt.Errorf("move transport type %s to contracts", t)
		}
	}
	switch x := t.Underlying().(type) {
	case *types.Basic:
		if x.Info()&(types.IsBoolean|types.IsInteger|types.IsFloat|types.IsString) != 0 && x.Kind() != types.Uintptr {
			return nil
		}
	case *types.Slice:
		return checkWireType(x.Elem(), path)
	case *types.Array:
		return checkWireType(x.Elem(), path)
	case *types.Map:
		key, ok := x.Key().Underlying().(*types.Basic)
		if !ok || key.Kind() != types.String {
			return fmt.Errorf("expected string map keys in %s", t)
		}
		if err := checkWireType(x.Key(), path); err != nil {
			return err
		}
		return checkWireType(x.Elem(), path)
	case *types.Struct:
		for f := range x.Fields() {
			if !f.Exported() {
				return fmt.Errorf("private state %s.%s in wire type", t, f.Name())
			}
			if err := checkWireType(f.Type(), path); err != nil {
				return fmt.Errorf("%s.%s: %w", t, f.Name(), err)
			}
		}
		return nil
	}
	return fmt.Errorf("unsafe wire type %s", t)
}
