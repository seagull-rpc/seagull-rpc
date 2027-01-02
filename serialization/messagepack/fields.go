package messagepack

import (
	"fmt"
	"reflect"
	"sync"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
	"github.com/vmihailenco/tagparser/v2"
)

type field struct {
	name      string
	index     []int
	typ       reflect.Type
	omitEmpty bool
	intern    bool
}

type fields struct {
	list         []field
	byName       map[string]field
	asArray      bool
	hasOmitEmpty bool
}

var fieldCache sync.Map // reflect.Type -> fields

// Match MessagePack's tags and embedded-field selection when walking a
// struct with custom leaves.
func fieldsFor(t reflect.Type) fields {
	if cached, ok := fieldCache.Load(t); ok {
		return cached.(fields)
	}
	fs := collectFields(t, make(map[reflect.Type]bool))
	fieldCache.Store(t, fs)
	return fs
}

func collectFields(t reflect.Type, visiting map[reflect.Type]bool) fields {
	fs := fields{byName: make(map[string]field)}
	if visiting[t] {
		return fs
	}
	visiting[t] = true
	defer delete(visiting, t)

	add := func(f field) {
		fs.list = append(fs.list, f)
		fs.byName[f.name] = f
		fs.hasOmitEmpty = fs.hasOmitEmpty || f.omitEmpty
	}
	omitEmpty := false
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		tag := tagparser.Parse(sf.Tag.Get("msgpack"))
		if sf.Name == "_msgpack" {
			fs.asArray = tag.HasOption("as_array") || tag.HasOption("asArray")
			omitEmpty = tag.HasOption("omitempty")
		}
		if tag.Name == "-" || (!sf.IsExported() && !sf.Anonymous) {
			continue
		}
		f := field{tag.Name, sf.Index, sf.Type, omitEmpty || tag.HasOption("omitempty"), tag.HasOption("intern") && !usesJSON(sf.Type)}
		if f.name == "" {
			f.name = sf.Name
		}
		base := sf.Type
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if sf.Anonymous && base.Kind() == reflect.Struct && !tag.HasOption("noinline") &&
			(tag.HasOption("inline") || !opaque(base) && !usesJSON(base)) && !visiting[base] {
			nested := collectFields(base, visiting)
			inline := true
			for _, embedded := range nested.list {
				if _, occupied := fs.byName[embedded.name]; occupied && !tag.HasOption("inline") {
					inline = false
					break
				}
			}
			if inline {
				for _, embedded := range nested.list {
					if _, occupied := fs.byName[embedded.name]; !occupied {
						embedded.index = append(append([]int(nil), f.index...), embedded.index...)
						add(embedded)
					}
				}
				fs.byName[f.name] = f
				continue
			}
		}
		add(f)
		if alias, ok := tag.Options["alias"]; ok {
			fs.byName[alias] = f
		}
	}
	return fs
}

func fieldValue(v reflect.Value, f field, allocate bool) reflect.Value {
	for _, index := range f.index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				if !allocate || !v.CanSet() {
					return reflect.Value{}
				}
				v.Set(reflect.New(v.Type().Elem()))
			}
			v = v.Elem()
		}
		v = v.Field(index)
	}
	return v
}

func isEmpty(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	if v.Kind() == reflect.Interface && !v.IsNil() {
		return isEmpty(v.Elem())
	}
	if v.CanInterface() {
		if z, ok := v.Interface().(interface{ IsZero() bool }); ok {
			return v.Kind() == reflect.Pointer && v.IsNil() || z.IsZero()
		}
	}
	if usesJSON(v.Type()) {
		return v.IsZero()
	}
	switch v.Kind() {
	case reflect.Slice, reflect.Map, reflect.String, reflect.Array:
		return v.Len() == 0
	case reflect.Struct:
		fs := fieldsFor(v.Type())
		for _, f := range fs.list {
			value := fieldValue(v, f, false)
			if value.IsValid() && (!f.omitEmpty || !isEmpty(value)) {
				return false
			}
		}
		return true
	default:
		return v.IsZero()
	}
}

func writeStruct(e *msgpack.Encoder, v reflect.Value, depth int) error {
	fs := fieldsFor(v.Type())
	list := fs.list
	if fs.hasOmitEmpty && !fs.asArray {
		list = make([]field, 0, len(fs.list))
		for _, f := range fs.list {
			value := fieldValue(v, f, false)
			if value.IsValid() && (!f.omitEmpty || !isEmpty(value)) {
				list = append(list, f)
			}
		}
	}
	if fs.asArray {
		if err := e.EncodeArrayLen(len(list)); err != nil {
			return err
		}
	} else if err := e.EncodeMapLen(len(list)); err != nil {
		return err
	}
	for _, f := range list {
		if !fs.asArray {
			if err := e.EncodeString(f.name); err != nil {
				return err
			}
		}
		value := fieldValue(v, f, false)
		if !value.IsValid() {
			if err := e.EncodeNil(); err != nil {
				return err
			}
		} else {
			e.UseInternedStrings(f.intern)
			err := writeValue(e, value, depth+1)
			e.UseInternedStrings(false)
			if err != nil {
				return fmt.Errorf("%s: %w", f.name, err)
			}
		}
	}
	return nil
}

func readStruct(d *msgpack.Decoder, v reflect.Value, code byte, depth int) error {
	fs := fieldsFor(v.Type())
	asArray := msgpcode.IsFixedArray(code) || code == msgpcode.Array16 || code == msgpcode.Array32
	var n int
	var err error
	if asArray {
		n, err = d.DecodeArrayLen()
		if err == nil && n != len(fs.list) {
			return fmt.Errorf("seagull.msgpack: array length %d for %v", n, v.Type())
		}
	} else {
		n, err = d.DecodeMapLen()
	}
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		var f field
		if asArray {
			f = fs.list[i]
		} else {
			name, err := d.DecodeString()
			if err != nil {
				return err
			}
			f = fs.byName[name]
		}
		if f.typ != nil {
			value := fieldValue(v, f, true)
			if value.IsValid() && value.CanSet() {
				d.UseInternedStrings(f.intern)
				err := readValue(d, value, depth+1)
				d.UseInternedStrings(false)
				if err != nil {
					return fmt.Errorf("%s: %w", f.name, err)
				}
				continue
			}
		}
		if err := d.Skip(); err != nil {
			return err
		}
	}
	return nil
}
