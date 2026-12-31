package rpc

import (
	"fmt"
	"sync"
	"testing"
)

func TestPermissionMethodOverridesService(t *testing.T) {
	for _, tt := range []struct {
		name               string
		p                  *Permission
		read, write, other bool
	}{
		{"no additional restrictions", nil, true, true, true},
		{"zero value", new(Permission), false, false, false},
		{"denied method on an allowed service", AllowOnly("Books"), true, false, false},
		{"allowed method on a denied service", DenyOnly("Books"), true, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.p != nil && tt.read {
				if tt.p.Allows("Books.Write") {
					tt.p.Deny("Books.Write")
				} else {
					tt.p.Allow("Books.Read")
				}
			}
			ep := NewEndpointWithPerm(nil, nil, tt.p)
			for method, want := range map[string]bool{"Books.Read": tt.read, "Books.Write": tt.write, "Bookshelf.Read": tt.other} {
				if got := ep.Allows(method); got != want {
					t.Errorf("%s: got %t, want %t", method, got, want)
				}
			}
		})
	}
}

func TestPermissionSnapshotAndConcurrentUpdates(t *testing.T) {
	p := AllowOnly("Lost")
	input := map[string]bool{"Books": true, "Books.Edit": false}
	p.Set(input)
	clear(input)
	if !p.Allows("Books.List") || p.Allows("Books.Edit") || p.Allows("Lost") {
		t.Fatal("Set must replace rules with an independent copy")
	}
	var wg sync.WaitGroup
	for i := range 32 {
		name := fmt.Sprintf("Extra.Method%d", i)
		wg.Go(func() {
			p.Allow(name)
			if !p.Allows(name) {
				t.Errorf("lost permission %s", name)
			}
			p.Deny(name)
		})
	}
	wg.Wait()
	if !p.Allows("Books.Read") || p.Allows("Books.Edit") {
		t.Fatal("rules for an unrelated service changed")
	}
	p.Set(nil)
	if p.Allows("Books.Read") {
		t.Fatal("empty AllowOnly policy must deny access")
	}
}
