package rpcgen

import (
	"errors"
	"fmt"
	"go/types"
	"log"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/tools/go/packages"
)

type config struct {
	Contracts, Service, Generated, ClientsDir, Library string
	ClientServices                                     map[string]string

	contractImport, stepsImport, serviceImport, generatedImport string
	moduleDir                                                   string
}

var cfg config

// Load reports loader failures separately from Go diagnostics in loaded packages. Show
// source paths and line numbers first.
func checkLoadedPackages(ps []*packages.Package, err error) error {
	if err != nil {
		return fmt.Errorf("could not load services and contracts: %w", err)
	}
	if packages.PrintErrors(ps) > 0 {
		return errors.New("fix the Go errors above in the services, contracts, or their dependencies")
	}
	if len(ps) != 2 {
		return fmt.Errorf("expected 2 Go packages for services and contracts, got %d", len(ps))
	}
	return nil
}

func loadConfig(file string) ([]*packages.Package, *packages.Package, *packages.Package) {
	data, err := os.ReadFile(file)
	if err != nil {
		log.Fatal(err)
	}
	if err := decodeConfig(data, &cfg); err != nil {
		log.Fatal(err)
	}
	if err := os.Chdir(filepath.Dir(file)); err != nil {
		log.Fatal(err)
	}
	for _, v := range []string{cfg.Contracts, cfg.Service, cfg.Generated, cfg.ClientsDir, cfg.Library} {
		if v == "" {
			log.Fatal("incomplete rpcgen configuration")
		}
	}
	ps, err := packages.Load(&packages.Config{Mode: packages.LoadSyntax | packages.NeedModule}, cfg.Service, cfg.Contracts)
	if err := checkLoadedPackages(ps, err); err != nil {
		log.Fatal(err)
	}
	service, contracts := ps[0], ps[1]
	servicePath, err := filepath.Abs(cfg.Service)
	if err != nil {
		log.Fatal(err)
	}
	if len(service.GoFiles) == 0 || filepath.Dir(service.GoFiles[0]) != servicePath {
		service, contracts = contracts, service
	}
	if service.Module == nil {
		log.Fatal("missing Go module")
	}
	importPath := func(dir string) string {
		abs, err := filepath.Abs(dir)
		if err != nil {
			log.Fatal(err)
		}
		rel, err := filepath.Rel(service.Module.Dir, abs)
		if err != nil || strings.HasPrefix(rel, "..") {
			log.Fatalf("%s outside module", dir)
		}
		return service.Module.Path + "/" + filepath.ToSlash(rel)
	}
	cfg.generatedImport = importPath(cfg.Generated)
	importPath(cfg.ClientsDir)
	cfg.moduleDir = service.Module.Dir
	cfg.contractImport = contracts.PkgPath
	cfg.serviceImport = service.PkgPath
	cfg.stepsImport = importPath(filepath.Join(cfg.Generated, "steps"))
	return ps, service, contracts
}

type method struct {
	key, binding   string
	q, res         *types.Named
	client, server []step
	roles          []string
}

func describe(service string, m *types.Func, skip skipped, executor string) method {
	key := service + "." + m.Name()
	sig := m.Signature()
	p := sig.Params()
	rp := cfg.Library + "/rpc"
	if (p.Len() != 3 && p.Len() != 4) || p.At(0).Type().String() != rp+".Request" || sig.Results().Len() != 1 || sig.Results().At(0).Type() != types.Universe.Lookup("error").Type() {
		log.Fatalf("%s: invalid RPC signature", key)
	}
	binding := "Bind"
	if p.Len() == 4 {
		switch p.At(2).Type().String() {
		case "io.Reader":
			binding = "BindStream"
		case rp + ".Duplex":
			binding = "BindDuplex"
		default:
			log.Fatalf("%s: expected io.Reader or rpc.Duplex", key)
		}
	}
	dto := func(i int) *types.Named {
		ptr, ok := p.At(i).Type().(*types.Pointer)
		if !ok {
			log.Fatalf("%s argument %d must be a pointer", key, i)
		}
		t, ok := ptr.Elem().(*types.Named)
		if !ok || t.Obj().Pkg() == nil || t.Obj().Pkg().Path() != cfg.contractImport {
			log.Fatalf("%s: expected a type from %s", key, cfg.contractImport)
		}
		return t
	}
	q, res := dto(1), dto(p.Len()-1)
	if err := checkJSONContract(q, "request"); err != nil {
		log.Fatalf("%s %v", key, err)
	}
	if err := checkJSONContract(res, "response"); err != nil {
		log.Fatalf("%s %v", key, err)
	}
	allowed, err := skip.access(q, rp, executor)
	if err != nil {
		log.Fatalf("%s: %v", key, err)
	}
	return method{key, binding, q, res, skip.plan(q, "Client"), skip.plan(q, "Server"), allowed}
}
