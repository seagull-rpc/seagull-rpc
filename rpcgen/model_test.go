package rpcgen

import (
	"errors"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

func TestCheckLoadedPackages(t *testing.T) {
	fail := errors.New("loader failed")
	if err := checkLoadedPackages(nil, fail); !errors.Is(err, fail) {
		t.Fatalf("lost the cause of the load error: %v", err)
	}
	ok := []*packages.Package{{ID: "service"}, {ID: "contracts"}}
	if err := checkLoadedPackages(ok, nil); err != nil {
		t.Fatal(err)
	}
	if err := checkLoadedPackages(ok[:1], nil); err == nil || !strings.Contains(err.Error(), "got 1") {
		t.Fatalf("unexpected package count: %v", err)
	}
	// Show source diagnostics even if the package set is incomplete.
	bad := []*packages.Package{{ID: "contracts", Errors: []packages.Error{{Pos: "note.go:4", Msg: "invalid field type"}}}}
	if err := checkLoadedPackages(bad, nil); err == nil || !strings.Contains(err.Error(), "Go errors") || strings.Contains(err.Error(), "<nil>") {
		t.Fatalf("compilation error: %v", err)
	}
}
