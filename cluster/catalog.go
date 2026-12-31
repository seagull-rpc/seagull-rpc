// Package cluster delegates selected RPC services to connected Go workers.
// Register services with a [Gateway] before accepting connections. A [Worker]
// connects to the gateway and advertises the services it can execute. The
// gateway keeps a local implementation for use when no worker is available.
package cluster

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

const joinMethod = "Node.Join"
const commitMethod = "Node.Commit"

// Manifest advertises a worker's build version, service contract identifiers,
// and concurrent call capacity. The gateway checks it before routing calls.
type Manifest struct {
	// Version must match the gateway's application build version.
	Version string
	// Services maps service names to their registered contract identifiers.
	Services map[string]string
	// Capacity limits concurrent calls reserved for this worker. The gateway
	// accepts values from 1 to 1024.
	Capacity int
}

type serviceContract struct {
	hash     string
	requires []rpc.Method
}

// Bindings belong to one node listener. Registering a dependency on another
// registry or for a different consumer cannot satisfy this service.
type binding struct {
	registry *rpc.Registry
	consumer string
	method   string
}

// CheckBindings verifies the generated requirements after wiring, before
// starting the listener. Node.Join also checks each advertised service.
func (g *Gateway) CheckBindings(reg *rpc.Registry) error {
	if reg == nil || reg == g.public {
		return fmt.Errorf("cluster: expected a private node registry")
	}
	for _, name := range slices.Sorted(maps.Keys(g.catalog)) {
		if err := g.checkService(reg, name); err != nil {
			return err
		}
	}
	return nil
}

func (g *Gateway) checkService(reg *rpc.Registry, name string) error {
	for _, want := range g.catalog[name].requires {
		if g.bound[binding{reg, name, want.Name}] != want {
			return fmt.Errorf("cluster: %s requires a compatible binding for %s", name, want.Name)
		}
	}
	return nil
}

// RequireImplementation panics if value is nil, including a typed nil.
// Generated wiring uses it to check implementations before startup.
func RequireImplementation(name string, value any) {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Invalid:
		panic("cluster: missing implementation of " + name)
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if v.IsNil() {
			panic("cluster: missing implementation of " + name)
		}
	}
}

// Include field order, tags, embedded types, cycles and stream mode. A build
// version is also required because a schema cannot describe middleware logic.
func signature(t reflect.Type, stack map[reflect.Type]bool) string {
	name := t.PkgPath() + "/" + t.Name()
	if stack[t] {
		return "@" + name
	}
	stack[t] = true
	defer delete(stack, t)
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return t.String() + "(" + signature(t.Elem(), stack) + ")"
	case reflect.Map:
		return "map[" + signature(t.Key(), stack) + "]" + signature(t.Elem(), stack)
	case reflect.Struct:
		var b strings.Builder
		b.WriteString(name)
		b.WriteByte('{')
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.IsExported() {
				fmt.Fprintf(&b, "%s:%t:%q:%s;", f.Name, f.Anonymous, f.Tag, signature(f.Type, stack))
			}
		}
		return b.String() + "}"
	default:
		return name + ":" + t.Kind().String()
	}
}

func mount(reg *rpc.Registry, s rpc.Service, place rpc.Placement) (string, serviceContract) {
	var service string
	var entries []string
	var contract serviceContract
	place.Describe = func(m rpc.Method) {
		if m.Mode == "dependency" {
			contract.requires = append(contract.requires, m)
			entries = append(entries, fmt.Sprintf("dependency:%s:%s:%s", m.Name, signature(m.Request, map[reflect.Type]bool{}), signature(m.Response, map[reflect.Type]bool{})))
			return
		}
		name, method, ok := strings.Cut(m.Name, ".")
		if !ok || name == "" || method == "" || name == "Node" || service != "" && name != service {
			panic("cluster: expected a single named service")
		}
		service = name
		entries = append(entries, fmt.Sprintf("%s:%s:%s:%s", method, m.Mode, signature(m.Request, map[reflect.Type]bool{}), signature(m.Response, map[reflect.Type]bool{})))
	}
	reg.Mount(s, place)
	if service == "" {
		panic("cluster: empty service")
	}
	sort.Strings(entries)
	contract.hash = fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(entries, "\n"))))
	return service, contract
}
