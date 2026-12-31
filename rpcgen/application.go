package rpcgen

import (
	"bytes"
	"fmt"
	"go/format"
	"go/types"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Generated code imports a package only if a constructor or a type uses it.
// Internal modules commonly share package names, so aliases are deterministic.
type imports struct {
	paths map[string]string
	fixed map[string]string
	used  map[string]bool
}

func newImports() *imports {
	i := &imports{
		paths: map[string]string{},
		used:  map[string]bool{},
		fixed: map[string]string{
			"context": "context", "errors": "errors", "fmt": "fmt", "net/http": "http", "sync": "sync",
			cfg.Library:                       "seagull",
			cfg.Library + "/rpc":              "rpc",
			cfg.Library + "/cluster":          "cluster",
			cfg.Library + "/cluster/nodehost": "nodehost",
			cfg.serviceImport:                 "service",
			cfg.contractImport:                "contracts",
		},
	}
	for _, name := range i.fixed {
		i.used[name] = true
	}
	for _, name := range []string{"ctx", "factory", "app", "err", "reg", "local", "release", "ready"} {
		i.used[name] = true
	}
	return i
}
func (i *imports) qual(p *types.Package) string {
	if p == nil {
		return ""
	}
	path := p.Path()
	if alias := i.paths[path]; alias != "" {
		return alias
	}
	name := p.Name()
	if fixed, ok := i.fixed[path]; ok {
		name = fixed
	} else if i.used[name] {
		for k := 2; ; k++ {
			alias := name + strconv.Itoa(k)
			if !i.used[alias] {
				name = alias
				break
			}
		}
	}
	i.used[name] = true
	i.paths[path] = name
	return name
}
func (i *imports) typeName(t types.Type) string { return types.TypeString(t, i.qual) }
func (i *imports) file(body *bytes.Buffer) (File, error) {
	used := selectors(body.Bytes())
	for path, alias := range i.fixed {
		if used[alias] {
			i.paths[path] = alias
		}
	}
	var src bytes.Buffer
	src.WriteString(header + "package server\nimport(\n")
	for _, path := range slices.Sorted(maps.Keys(i.paths)) {
		fmt.Fprintf(&src, "%s %q\n", i.paths[path], path)
	}
	src.WriteString(")\n")
	src.Write(body.Bytes())
	code, err := format.Source(src.Bytes())
	if err != nil {
		return File{}, fmt.Errorf("format application wiring: %w", err)
	}
	return File{filepath.Join(cfg.Generated, "server", "application_gen.go"), code}, nil
}

// The application owns all resources, including any opened before a factory
// method fails. Close exactly once on rollback or after a successful build.
func (a *assembly) begin(dst *bytes.Buffer) {
	dst.WriteString(`
 if factory==nil {err=errors.New("nil service.Factory");return}
 release:=sync.OnceValue(func() error {`)
	if a.closeFactory {
		dst.WriteString("return factory.Close()")
	} else {
		dst.WriteString("return nil")
	}
	dst.WriteString(`})
 ready:=false
 defer func(){ if !ready{err=errors.Join(err,release())} }()
`)
}
func (a *assembly) create(dst *bytes.Buffer, name string, node bool) {
	var params []string
	var dependencies []factoryDependency
	if root := a.roots[name]; root != nil {
		dependencies = root.deps
	} else if adapter := a.adapters[name]; adapter != nil {
		dependencies = adapter.deps
	}
	for _, dependency := range dependencies {
		switch dependency.kind {
		case "Telemetry", "Logger":
			params = append(params, fmt.Sprintf(",seagull.Service%s(ctx,%q)", dependency.kind, name))
		case "callback":
			if node {
				params = append(params, ",Remote"+dependency.name+"{}")
			} else {
				params = append(params, ",instance"+dependency.name)
			}
		}
	}
	fmt.Fprintf(dst, "instance%s,err:=factory.%s(ctx%s)\n", name, name, strings.Join(params, ""))
	fmt.Fprintf(dst, "if err!=nil{err=fmt.Errorf(%q,err);return}\n", "Factory."+name+": %w")
	fmt.Fprintf(dst, "if instance%s==nil{err=errors.New(%q);return}\n", name, "Factory."+name+" returned nil")
}

func (a *assembly) routing(name string) (string, error) {
	obj := a.service.Scope().Lookup(name + "Placement")
	if obj == nil {
		return "cluster.Access{}, nil", nil
	}
	if fn, ok := obj.(*types.Func); ok {
		sig := fn.Signature()
		if sig.Params().Len() == 0 && sig.Results().Len() == 2 && sig.Results().At(0).Type().String() == cfg.Library+"/cluster.Access" && sig.Results().At(1).Type().String() == cfg.Library+"/cluster.Router" {
			return "service." + fn.Name() + "()", nil
		}
	}
	return "", fmt.Errorf("%sPlacement must be func() (cluster.Access,cluster.Router)", name)
}

func (a *assembly) applicationFiles() ([]File, error) {
	var body bytes.Buffer
	imp := newImports()
	roots := slices.Sorted(maps.Keys(a.roots))
	profiles := slices.Sorted(maps.Keys(a.nodes))
	callbacks := slices.Sorted(maps.Keys(a.adapters))
	enabled := len(profiles) > 0
	version := strconv.Quote(a.module + "/1")
	if obj := a.service.Scope().Lookup("ApplicationVersion"); obj != nil {
		value, ok := obj.(*types.Const)
		if !ok || value.Val().Kind().String() != "String" || value.Val().ExactString() == `""` {
			return nil, fmt.Errorf("ApplicationVersion must be a nonempty string constant")
		}
		version = "service.ApplicationVersion"
	}
	fmt.Fprintf(&body, "// ApplicationVersion is the application version used to check node compatibility.\nconst ApplicationVersion=%s\n", version)
	if err := a.adaptersFor(&body, imp); err != nil {
		return nil, err
	}
	body.WriteString(`
// Application holds the service instances and owns the resources managed by its factory.
type Application struct {
 release func()error
 // Gateway is set by Register when node profiles are configured.
 Gateway *cluster.Gateway
`)
	if enabled && a.nodeServer {
		body.WriteString("nodeServer nodehost.ServerFactory\n")
	}
	for _, root := range roots {
		fmt.Fprintf(&body, "// %s is the local implementation of the %s RPC service.\n", root, root)
		fmt.Fprintf(&body, "%s *service.%s\n", root, root)
	}
	for _, cb := range callbacks {
		if len(a.adapters[cb].roots) > 0 {
			fmt.Fprintf(&body, "owner%s %s\n", cb, imp.typeName(a.adapters[cb].iface))
		}
	}
	body.WriteString(`}

// Close releases the resources managed by the application's factory.
// Repeated calls return the result of the first call.
func(a *Application) Close()error{return a.release()}

// NewApplication builds the local services and their dependencies with factory.
// It returns an error if factory is nil or a constructor fails or returns nil.
// If construction fails, it calls the factory's Close method, if provided,
// and joins any cleanup error with the construction error.
func NewApplication(ctx context.Context,factory *service.Factory)(app *Application,err error){
`)
	a.begin(&body)
	for _, cb := range callbacks {
		a.create(&body, cb, false)
	}
	for _, name := range roots {
		a.create(&body, name, false)
	}
	body.WriteString("ready=true\nreturn &Application{release:release,")
	if enabled && a.nodeServer {
		body.WriteString("nodeServer:factory.NodeServer,")
	}
	for _, root := range roots {
		fmt.Fprintf(&body, "%s:instance%s,", root, root)
	}
	for _, cb := range callbacks {
		if len(a.adapters[cb].roots) > 0 {
			fmt.Fprintf(&body, "owner%s:instance%s,", cb, cb)
		}
	}
	body.WriteString("},nil\n}\n")
	body.WriteString("// RegisterLocal registers all services for local execution.\n")
	body.WriteString("func(a *Application) RegisterLocal(reg *rpc.Registry){\n")
	for _, root := range roots {
		fmt.Fprintf(&body, "reg.RegisterService(Bind%s(a.%s))\n", root, root)
	}
	body.WriteString("}\n")
	body.WriteString("// Register registers the application services.\n// If node profiles are configured, it creates the gateway for services that can run on nodes.\n")
	body.WriteString("func(a *Application) Register(reg *rpc.Registry){\n")
	if !enabled {
		body.WriteString(`a.RegisterLocal(reg)
}

// ServeNodes returns a no-op close function because this build has no node profiles.
func (*Application) ServeNodes(context.Context,*http.ServeMux,string,nodehost.ServerFactory,...rpc.Compression)(func()error,error){return func()error{return nil},nil}

// IssueNode returns an error because this build has no node profiles.
func IssueNode(string,[]string,func()([]byte,error))error{return errors.New("no node profiles in this build")}

// NodeProfiles returns nil because this build has no node profiles.
func NodeProfiles()map[string][]string{return nil}
`)
	} else {
		body.WriteString("g:=cluster.New(ApplicationVersion,reg)\na.Gateway=g\n")
		distributed := map[string]bool{}
		for _, p := range profiles {
			for _, name := range a.nodes[p].Services {
				distributed[name] = true
			}
		}
		for _, root := range roots {
			if !distributed[root] {
				fmt.Fprintf(&body, "reg.RegisterService(Bind%s(a.%s))\n", root, root)
				continue
			}
			placement, err := a.routing(root)
			if err != nil {
				return nil, err
			}
			if strings.HasPrefix(placement, "service.") {
				fmt.Fprintf(&body, "{ access,router:=%s; g.RegisterRouted(Bind%s(a.%s),access,router) }\n", placement, root, root)
			} else {
				fmt.Fprintf(&body, "g.Register(Bind%s(a.%s),cluster.Access{})\n", root, root)
			}
		}
		body.WriteString("}\n\n// NodeProfiles returns a fresh map from node profile names to their service names.\nfunc NodeProfiles() map[string][]string{return map[string][]string{\n")
		for _, p := range profiles {
			fmt.Fprintf(&body, "%q:%#v,\n", p, a.nodes[p].Services)
		}
		body.WriteString(`}}

// IssueNode writes a node credential for the profile, node ID, and output path
// specified in args. It uses dir by default and calls loadPin only for the
// standard channel.
func IssueNode(dir string,args []string,loadPin func()([]byte,error))error{return nodehost.IssueCLI(NodeProfiles(),dir,args,loadPin)}

// ServeNodes starts the node control listener and returns its close function.
// Call Register first. Without a gateway, ServeNodes returns a no-op close function.
// If startup fails, ServeNodes returns an error and no close function.
`)
		if a.nodeServer {
			body.WriteString("// The application's factory configures the listener.\n")
		}
		body.WriteString(`func(a *Application) ServeNodes(ctx context.Context,mux *http.ServeMux,dir string,configure nodehost.ServerFactory,compression ...rpc.Compression)(func()error,error){
 if a.Gateway==nil{return func()error{return nil},nil}
`)
		if a.nodeServer {
			body.WriteString("configure=a.nodeServer\n")
		}
		body.WriteString("return nodehost.Serve(ctx,mux,dir,NodeProfiles(),a.Gateway,func(control *rpc.Registry){\n")
		for _, cb := range callbacks {
			if len(a.adapters[cb].roots) == 0 {
				continue
			}
			fmt.Fprintf(&body, "BindServerOnly%s(a.Gateway,control,a.owner%s)\n", cb, cb)
		}
		body.WriteString("},configure,compression...)\n}\n")
		a.nodePlan(&body)
	}
	// A fresh table for integration harnesses. No executable selects its
	// roots at runtime. Each generated main refers to exactly one builder.
	body.WriteString(`
// NodeBuilder constructs the services for a node profile.
// On success, the caller must call the returned function to release the factory's resources.
type NodeBuilder func(context.Context,*service.Factory)([]rpc.Service,func()error,error)

// NodeBuilders returns a fresh map from node profile names to their builders.
func NodeBuilders()map[string]NodeBuilder{return map[string]NodeBuilder{
`)
	for _, p := range profiles {
		fmt.Fprintf(&body, "%q:%s,\n", p, buildName(p))
	}
	body.WriteString("}}\n")
	var files []File
	for _, p := range profiles {
		f, err := nodeMain(p, a.nodeClient)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
		fmt.Fprintf(&body, "// %s builds the services for node profile %q.\n// On success, the caller must call closeNode. If construction fails,\n// the builder closes factory if it provides Close and returns any cleanup error\n// along with the construction error.\n", buildName(p), p)
		fmt.Fprintf(&body, "func %s(ctx context.Context,factory *service.Factory)(services []rpc.Service,closeNode func()error,err error){\n", buildName(p))
		a.begin(&body)
		for _, name := range a.nodes[p].Services {
			a.create(&body, name, true)
		}
		body.WriteString("services=[]rpc.Service{")
		for _, name := range a.nodes[p].Services {
			fmt.Fprintf(&body, "Bind%s(instance%s),", name, name)
		}
		body.WriteString("}\nready=true\nreturn services,release,nil\n}\n")
	}
	f, err := imp.file(&body)
	return append(files, f), err
}
