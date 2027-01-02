package rpcgen

import (
	"fmt"
	"go/types"
	"reflect"

	"github.com/vmihailenco/tagparser/v2"
)

// Check the declared wire shape before selecting any client language.
func checkJSONContract(t types.Type, path string) error {
	return walkJSONContract(t, path, false, make(map[contractVisit]bool))
}

type contractVisit struct {
	typ    types.Type
	inline bool
}

func walkJSONContract(t types.Type, path string, inline bool, seen map[contractVisit]bool) error {
	t = types.Unalias(t)
	visit := contractVisit{t, inline}
	if seen[visit] {
		return nil
	}
	seen[visit] = true
	if named, ok := t.(*types.Named); ok {
		obj := named.Obj()
		if obj.Pkg() != nil {
			switch obj.Pkg().Path() + "." + obj.Name() {
			case "time.Time", "encoding/json.RawMessage", "encoding/json/jsontext.Value":
				return nil
			}
		}
	}
	jsonEncoder := hasByteEncoder(contractMethod(t, "MarshalJSON"))
	if jsonEncoder && !hasJSONDecoder(contractMethod(t, "UnmarshalJSON")) {
		return fmt.Errorf("%s: %s implements MarshalJSON; add UnmarshalJSON([]byte) error", path, t)
	}
	if !inline && (jsonEncoder || hasMessagePackEncoder(t)) {
		return nil
	}
	switch v := t.Underlying().(type) {
	case *types.Pointer:
		return walkJSONContract(v.Elem(), path, inline, seen)
	case *types.Slice:
		return walkJSONContract(v.Elem(), path+"[]", false, seen)
	case *types.Array:
		return walkJSONContract(v.Elem(), path+"[]", false, seen)
	case *types.Map:
		if err := walkJSONContract(v.Key(), path+"[key]", false, seen); err != nil {
			return err
		}
		return walkJSONContract(v.Elem(), path+"[value]", false, seen)
	case *types.Struct:
		for i := 0; i < v.NumFields(); i++ {
			field := v.Field(i)
			tag := tagparser.Parse(reflect.StructTag(v.Tag(i)).Get("msgpack"))
			if tag.Name == "-" || !field.Exported() && !field.Embedded() {
				continue
			}
			base := field.Type().Underlying()
			if p, ok := base.(*types.Pointer); ok {
				base = p.Elem().Underlying()
			}
			_, structField := base.(*types.Struct)
			inline := structField && field.Embedded() && tag.HasOption("inline") && !tag.HasOption("noinline")
			if err := walkJSONContract(field.Type(), path+"."+field.Name(), inline, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

func contractMethod(t types.Type, name string) *types.Signature {
	obj, _, _ := types.LookupFieldOrMethod(t, true, nil, name)
	if f, ok := obj.(*types.Func); ok {
		return f.Signature()
	}
	return nil
}

func hasMessagePackEncoder(t types.Type) bool {
	for _, name := range []string{"MarshalMsgpack", "MarshalBinary", "MarshalText"} {
		if hasByteEncoder(contractMethod(t, name)) {
			return true
		}
	}
	s := contractMethod(t, "EncodeMsgpack")
	if s == nil || s.Variadic() || s.Params().Len() != 1 ||
		s.Results().Len() != 1 || !types.Identical(s.Results().At(0).Type(), types.Universe.Lookup("error").Type()) {
		return false
	}
	ptr, ok := types.Unalias(s.Params().At(0).Type()).(*types.Pointer)
	if !ok {
		return false
	}
	name, ok := types.Unalias(ptr.Elem()).(*types.Named)
	return ok && name.Obj().Name() == "Encoder" && name.Obj().Pkg() != nil &&
		name.Obj().Pkg().Path() == "github.com/vmihailenco/msgpack/v5"
}

func hasByteEncoder(s *types.Signature) bool {
	return s != nil && s.Params().Len() == 0 && s.Results().Len() == 2 &&
		types.Identical(s.Results().At(0).Type(), types.NewSlice(types.Typ[types.Byte])) &&
		types.Identical(s.Results().At(1).Type(), types.Universe.Lookup("error").Type())
}

func hasJSONDecoder(s *types.Signature) bool {
	return s != nil && !s.Variadic() && s.Params().Len() == 1 && s.Results().Len() == 1 &&
		types.Identical(s.Params().At(0).Type(), types.NewSlice(types.Typ[types.Byte])) &&
		types.Identical(s.Results().At(0).Type(), types.Universe.Lookup("error").Type())
}
