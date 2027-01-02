package messagepack

import (
	"bytes"
	"encoding"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// Walk only containers that can hold custom values. Let MessagePack handle
// the other types, including timestamps, binary fields and existing codecs.
var (
	marshaler    = reflect.TypeFor[json.Marshaler]()
	unmarshaler  = reflect.TypeFor[json.Unmarshaler]()
	legacyCodecs = [...]reflect.Type{
		reflect.TypeFor[msgpack.CustomEncoder](), reflect.TypeFor[msgpack.Marshaler](),
		reflect.TypeFor[encoding.BinaryMarshaler](), reflect.TypeFor[encoding.TextMarshaler](),
		reflect.TypeFor[msgpack.CustomDecoder](), reflect.TypeFor[msgpack.Unmarshaler](),
		reflect.TypeFor[encoding.BinaryUnmarshaler](), reflect.TypeFor[encoding.TextUnmarshaler](),
	}
	paths sync.Map // valuePath -> bool
)

func implements(t, iface reflect.Type) bool {
	return t.Implements(iface) || reflect.PointerTo(t).Implements(iface)
}

func usesJSON(t reflect.Type) bool {
	return t != reflect.TypeFor[time.Time]() && t != reflect.TypeFor[json.RawMessage]() && implements(t, marshaler)
}

func opaque(t reflect.Type) bool {
	for _, codec := range legacyCodecs {
		if implements(t, codec) {
			return true
		}
	}
	return false
}

type valuePath struct {
	typ    reflect.Type
	decode bool
}

func special(t reflect.Type, decode bool) bool {
	key := valuePath{t, decode}
	if found, ok := paths.Load(key); ok {
		return found.(bool)
	}
	found := hasSpecial(t, decode, make(map[reflect.Type]bool))
	paths.Store(key, found)
	return found
}

func hasSpecial(t reflect.Type, decode bool, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	if t.Kind() == reflect.Pointer {
		return hasSpecial(t.Elem(), decode, seen)
	}
	if usesJSON(t) {
		return true
	}
	if opaque(t) {
		return false
	}
	switch t.Kind() {
	case reflect.Float32, reflect.Float64:
		return decode
	case reflect.Interface:
		return !decode // Dynamic values may use the JSON codec on write.
	case reflect.Slice, reflect.Array:
		return hasSpecial(t.Elem(), decode, seen)
	case reflect.Map:
		return hasSpecial(t.Key(), decode, seen) || hasSpecial(t.Elem(), decode, seen)
	case reflect.Struct:
		for _, f := range fieldsFor(t).list {
			if hasSpecial(f.typ, decode, seen) {
				return true
			}
		}
	}
	return false
}

func encodeValue(value any) ([]byte, error) {
	if value == nil || !special(reflect.TypeOf(value), false) {
		return msgpack.Marshal(value)
	}
	var b bytes.Buffer
	err := writeValue(msgpack.NewEncoder(&b), reflect.ValueOf(value), 0)
	return b.Bytes(), err
}

func writeValue(e *msgpack.Encoder, v reflect.Value, depth int) error {
	if !special(v.Type(), false) {
		return e.EncodeValue(v)
	}
	if depth > 1000 {
		return fmt.Errorf("seagull.msgpack: value nesting exceeds the limit")
	}
	t := v.Type()
	if t.Kind() == reflect.Pointer || t.Kind() == reflect.Interface {
		if v.IsNil() {
			return e.EncodeNil()
		}
		return writeValue(e, v.Elem(), depth+1)
	}
	if usesJSON(t) {
		// Map elements and values passed by copy are not addressable.
		if !t.Implements(marshaler) {
			if !v.CanAddr() {
				copy := reflect.New(t).Elem()
				copy.Set(v)
				v = copy
			}
			v = v.Addr()
		}
		raw, err := v.Interface().(json.Marshaler).MarshalJSON()
		if err != nil {
			return fmt.Errorf("seagull.msgpack: encode JSON for %v: %w", t, err)
		}
		if !utf8.Valid(raw) || !json.Valid(raw) {
			return fmt.Errorf("seagull.msgpack: %v returned invalid JSON", t)
		}
		return e.WithDict(nil, func(e *msgpack.Encoder) error {
			return e.EncodeString(string(raw))
		})
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Array:
		if t.Kind() == reflect.Slice && v.IsNil() {
			return e.EncodeNil()
		}
		if err := e.EncodeArrayLen(v.Len()); err != nil {
			return err
		}
		for i := 0; i < v.Len(); i++ {
			if err := writeValue(e, v.Index(i), depth+1); err != nil {
				return err
			}
		}
	case reflect.Map:
		if v.IsNil() {
			return e.EncodeNil()
		}
		if err := e.EncodeMapLen(v.Len()); err != nil {
			return err
		}
		for entries := v.MapRange(); entries.Next(); {
			if err := writeValue(e, entries.Key(), depth+1); err != nil {
				return err
			}
			if err := writeValue(e, entries.Value(), depth+1); err != nil {
				return err
			}
		}
	case reflect.Struct:
		return writeStruct(e, v, depth)
	}
	return nil
}

func decodeValue(data []byte, destination any) error {
	v := reflect.ValueOf(destination)
	if v.Kind() != reflect.Pointer || v.IsNil() || !special(v.Type().Elem(), true) {
		return msgpack.Unmarshal(data, destination)
	}
	return readValue(msgpack.NewDecoder(bytes.NewReader(data)), v.Elem(), 0)
}

func readValue(d *msgpack.Decoder, v reflect.Value, depth int) error {
	t := v.Type()
	if !special(t, true) {
		return d.DecodeValue(v)
	}
	if depth > 1000 {
		return fmt.Errorf("seagull.msgpack: value nesting exceeds the limit")
	}
	code, err := d.PeekCode()
	if err != nil {
		return err
	}
	if code == msgpcode.Nil {
		v.SetZero()
		return d.DecodeNil()
	}
	if t.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(t.Elem()))
		}
		return readValue(d, v.Elem(), depth+1)
	}
	if usesJSON(t) {
		if !implements(t, unmarshaler) {
			return fmt.Errorf("seagull.msgpack: %v must implement UnmarshalJSON to receive this value", t)
		}
		if !msgpcode.IsString(code) {
			return fmt.Errorf("seagull.msgpack: expected JSON text for %v", t)
		}
		raw, err := d.DecodeString()
		if err != nil {
			return err
		}
		if !utf8.ValidString(raw) || !json.Valid([]byte(raw)) {
			return fmt.Errorf("seagull.msgpack: invalid JSON for %v", t)
		}
		return v.Addr().Interface().(json.Unmarshaler).UnmarshalJSON([]byte(raw))
	}
	switch t.Kind() {
	case reflect.Float32, reflect.Float64:
		n, err := readFloat(d, code)
		if err != nil {
			return err
		}
		if t.Kind() == reflect.Float32 && !math.IsInf(n, 0) && math.Abs(n) > math.MaxFloat32 {
			return fmt.Errorf("seagull.msgpack: %g is outside the float32 range", n)
		}
		v.SetFloat(n)
	case reflect.Slice, reflect.Array:
		n, err := d.DecodeArrayLen()
		if err != nil {
			return err
		}
		if t.Kind() == reflect.Array && n != v.Len() {
			return fmt.Errorf("seagull.msgpack: array length %d for %v", n, t)
		}
		if t.Kind() == reflect.Slice {
			v.Set(reflect.MakeSlice(t, 0, min(n, 128)))
		}
		for i := 0; i < n; i++ {
			if t.Kind() == reflect.Slice {
				v.Set(reflect.Append(v, reflect.Zero(t.Elem())))
			}
			if err := readValue(d, v.Index(i), depth+1); err != nil {
				return err
			}
		}
	case reflect.Map:
		n, err := d.DecodeMapLen()
		if err != nil {
			return err
		}
		if n < 0 {
			v.SetZero()
			return nil
		}
		if v.IsNil() {
			v.Set(reflect.MakeMapWithSize(t, min(n, 128)))
		}
		for i := 0; i < n; i++ {
			key, item := reflect.New(t.Key()).Elem(), reflect.New(t.Elem()).Elem()
			if err := readValue(d, key, depth+1); err != nil {
				return err
			}
			if err := readValue(d, item, depth+1); err != nil {
				return err
			}
			v.SetMapIndex(key, item)
		}
	case reflect.Struct:
		return readStruct(d, v, code, depth)
	}
	return nil
}

// DecodeFloat64 accepts both float widths and signed integers. Read uint64
// explicitly because the MessagePack decoder otherwise converts it via int64.
func readFloat(d *msgpack.Decoder, code byte) (float64, error) {
	if code == msgpcode.Uint64 {
		n, err := d.DecodeUint64()
		return float64(n), err
	}
	return d.DecodeFloat64()
}
