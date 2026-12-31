package rpcgen

import (
	"encoding/json"
	"fmt"
	"go/types"
	"maps"
	"path/filepath"
	"slices"
)

type graphService struct {
	Name      string   `json:"name"`
	Factory   string   `json:"factory"`
	Admission []string `json:"admission,omitempty"`
}
type callbackInfo struct {
	Root        string `json:"root"`
	Dependency  string `json:"dependency"`
	Declaration string `json:"declaration"`
	Adapter     string `json:"adapter"`
}
type profileGraph struct {
	Name      string         `json:"name"`
	Roots     []string       `json:"services"`
	Callbacks []callbackInfo `json:"serverOnly"`
}

func graphType(t types.Type) *types.Named {
	t = types.Unalias(t)
	if p, ok := t.(*types.Pointer); ok {
		t = types.Unalias(p.Elem())
	}
	n, ok := t.(*types.Named)
	if !ok || n.Obj().Pkg() == nil {
		return nil
	}
	switch n.Underlying().(type) {
	case *types.Struct, *types.Interface:
		return n
	}
	return nil
}

func (b *builder) dependencyGraph() File {
	services := []graphService{}
	for _, root := range slices.Sorted(maps.Keys(b.tree.roots)) {
		services = append(services, graphService{root, "Factory." + root, b.admission[root]})
	}
	data, err := json.MarshalIndent(struct {
		Services []graphService `json:"services"`
		Nodes    []profileGraph `json:"nodes"`
	}{services, b.tree.profiles}, "", "  ")
	if err != nil {
		panic(err)
	}
	return File{filepath.Join(cfg.Generated, "dependencies.json"), append(data, '\n')}
}
func (a *assembly) warnings() []string {
	var items []string
	for _, p := range a.profiles {
		for _, cb := range p.Callbacks {
			items = append(items, fmt.Sprintf("WARNING [SG001] Server-only dependency\nNode profile: %s\nRoot service: %s\nDependency: %s\nPath: %s\nDeclaration: %s\n%s embeds rpc.ServerOnly. Calls via %s require reverse RPC.", p.Name, cb.Root, cb.Dependency, cb.Root+" → "+cb.Dependency, cb.Declaration, cb.Dependency, cb.Adapter))
		}
	}
	return items
}
