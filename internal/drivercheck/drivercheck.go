// Package drivercheck validates application-provided drivers before first use.
package drivercheck

import "reflect"

// Nil reports whether v is nil or contains a typed nil.
func Nil(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return r.IsNil()
	}
	return false
}
