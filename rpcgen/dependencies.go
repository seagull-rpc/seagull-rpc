package rpcgen

import (
	"bytes"
	"fmt"
	"go/types"
	"maps"
	"slices"
	"strings"
)

// Each adapter is emitted once per interface, even with several profiles.
// Only roots with a real boundary can invoke the corresponding private RPC.
func (a *assembly) adaptersFor(src *bytes.Buffer, imports *imports) error {
	for _, name := range slices.Sorted(maps.Keys(a.adapters)) {
		if len(a.adapters[name].roots) == 0 {
			continue
		}
		if _, exists := a.roots["ServerOnly"+name]; exists {
			return fmt.Errorf("generated name conflict: BindServerOnly%s would bind both service ServerOnly%s and private interface %s", name, name, name)
		}
		dep := a.adapters[name]
		it := dep.iface.Underlying().(*types.Interface)
		var handlers, describe bytes.Buffer
		iface := imports.typeName(dep.iface)
		fmt.Fprintf(src, "// Remote%s implements %s on a worker by calling the gateway.\n// Each call requires the context of an active worker invocation.\n", name, iface)
		fmt.Fprintf(src, "type Remote%s struct{}\nvar _ %s = Remote%s{}\n", name, iface, name)
		fmt.Fprintf(&handlers, "// BindServerOnly%s registers local on the node control registry for the services that depend on it.\n// The caller owns local. BindServerOnly%s panics if local is nil.\n", name, name)
		fmt.Fprintf(&handlers, "func BindServerOnly%s(g *cluster.Gateway,reg *rpc.Registry,local %s){\ncluster.RequireImplementation(%q,local)\n", name, iface, name)
		fmt.Fprintf(&describe, "func describe%s(reg *rpc.Registry){\n", name)
		for i := 0; i < it.NumMethods(); i++ {
			fn := it.Method(i)
			if err := emitDependency(src, &handlers, &describe, name, dep.roots, fn); err != nil {
				return fmt.Errorf("%s.%s: %w", name, fn.Name(), err)
			}
		}
		handlers.WriteString("}\n")
		describe.WriteString("}\n")
		src.Write(handlers.Bytes())
		src.Write(describe.Bytes())
	}
	return nil
}

func (a *assembly) emitRequirements(dst *bytes.Buffer, consumer string) {
	for _, name := range slices.Sorted(maps.Keys(a.adapters)) {
		if slices.Contains(a.adapters[name].roots, consumer) {
			fmt.Fprintf(dst, "describe%s(reg)\n", name)
		}
	}
}

func emitDependency(src, handlers, describe *bytes.Buffer, dep string, consumers []string, fn *types.Func) error {
	sig := fn.Type().(*types.Signature)
	p, v := sig.Params(), sig.Results()
	if !fn.Exported() || sig.Variadic() || p.Len() == 0 || v.Len() == 0 || !types.Identical(v.At(v.Len()-1).Type(), types.Universe.Lookup("error").Type()) {
		return fmt.Errorf("expected an exported method with context and final error")
	}
	var bad string
	typename := func(t types.Type) string {
		return types.TypeString(t, func(pkg *types.Package) string {
			switch pkg.Path() {
			case "context":
				return "context"
			case cfg.Library + "/rpc":
				return "rpc"
			case cfg.contractImport:
				return "contracts"
			case cfg.serviceImport:
				return "service"
			}
			bad = pkg.Path()
			return pkg.Name()
		})
	}
	ctx := typename(p.At(0).Type())
	if ctx != "context.Context" && ctx != "rpc.Request" {
		return fmt.Errorf("first parameter must be context.Context or rpc.Request")
	}
	key := "Dependency." + dep + "." + fn.Name()
	base := "dep" + dep + "_" + fn.Name()
	var inputs, outputs, params, results, values, args, fields []string
	for i := 1; i < p.Len(); i++ {
		if err := checkWireType(p.At(i).Type(), map[types.Type]bool{}); err != nil {
			return err
		}
		t := typename(p.At(i).Type())
		f := fmt.Sprintf("P%d", i)
		inputs = append(inputs, f+" "+t)
		params = append(params, ", "+f+" "+t)
		values = append(values, f+":"+f)
		args = append(args, ", in."+f)

	}
	for i := 0; i < v.Len()-1; i++ {
		if err := checkWireType(v.At(i).Type(), map[types.Type]bool{}); err != nil {
			return err
		}
		t := typename(v.At(i).Type())
		f := fmt.Sprintf("R%d", i)
		outputs = append(outputs, f+" "+t)
		results = append(results, t+", ")
		fields = append(fields, "out."+f+", ")
	}
	if bad != "" {
		return fmt.Errorf("move transport type from %s to contracts", bad)
	}
	fmt.Fprintf(src, "type %sIn struct{%s}\ntype %sOut struct{%s}\n", base, strings.Join(inputs, ";"), base, strings.Join(outputs, ";"))
	list := strings.Join(fields, "")
	fmt.Fprintf(src, "// %s calls the gateway on behalf of the worker invocation in ctx.\n// It returns an error if ctx has no active invocation or the remote call fails.\n", fn.Name())
	fmt.Fprintf(src, "func (Remote%s) %s(ctx %s%s)(%serror){var out %sOut;err:=cluster.CallDependency(ctx,%q,%sIn{%s},&out);return %serr}\n", dep, fn.Name(), ctx, strings.Join(params, ""), strings.Join(results, ""), base, key, base, strings.Join(values, ","), list)
	handler := fmt.Sprintf("func(r rpc.Request,in *%sIn,out *%sOut)error{var err error;%serr=local.%s(r%s);return err}", base, base, list, fn.Name(), strings.Join(args, ""))
	if len(consumers) == 1 {
		fmt.Fprintf(handlers, "cluster.BindDependency(g,reg,%q,%q,%s)\n", consumers[0], key, handler)
	} else {
		fmt.Fprintf(handlers, "cluster.BindDependencyFor(g,reg,%#v,%q,%s)\n", consumers, key, handler)
	}
	fmt.Fprintf(describe, "rpc.DescribeDependency[%sIn,%sOut](reg,%q)\n", base, base, key)
	return nil
}
