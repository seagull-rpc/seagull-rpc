package rpc

import (
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

func BenchmarkMethodAccess(b *testing.B) {
	for _, tc := range []struct{ name, rule string }{
		{"exact", "Books.Read"}, {"service", "Books"}, {"denied", "Journal"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e := NewEndpointWithPerm(nil, nil, AllowOnly(tc.rule))
			b.ReportAllocs()
			for b.Loop() {
				e.Allows("Books.Read")
			}
		})
	}
}

// Include the role lookup from the same store used by a live session.
func BenchmarkRoleAccess(b *testing.B) {
	for _, tc := range []struct {
		name, rule string
		role       Role
		want       bool
	}{
		{"exact", "Books.Read", "reader", true},
		{"service", "Books", "reader", true},
		{"denied", "Books.Read", Guest, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			reg := NewRegistry()
			reg.RequireRoles(tc.rule, "reader", "admin")
			e := NewEndpointWithPerm(nil, reg, AllowOnly("Books.Read"))
			if err := e.InitStore(drivercontrol.Key{}, b.Context(), "bench", nil, tc.role, true); err != nil {
				b.Fatal(err)
			}
			if e.Allows("Books.Read") != tc.want {
				b.Fatal("incorrect decision")
			}
			b.ReportAllocs()
			for b.Loop() {
				e.Allows("Books.Read")
			}
		})
	}
}
