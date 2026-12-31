package rpcgen

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/format"
	"io"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type nodeProfile struct {
	Services []string
}

// encoding/json overwrites duplicate map keys. Reject them before selecting
// services so configuration order cannot silently grant extra capabilities.
func uniqueKeys(d *json.Decoder) error {
	tok, err := d.Token()
	if err != nil {
		return err
	}
	switch tok {
	case json.Delim('{'):
		keys := map[string]bool{}
		for d.More() {
			name, err := d.Token()
			if err != nil {
				return err
			}
			key := strings.ToLower(name.(string))
			if keys[key] {
				return fmt.Errorf("duplicate declaration %q", name)
			}
			keys[key] = true
			if err := uniqueKeys(d); err != nil {
				return err
			}
		}
		_, err = d.Token()
	case json.Delim('['):
		for d.More() {
			if err := uniqueKeys(d); err != nil {
				return err
			}
		}
		_, err = d.Token()
	}
	return err
}

func decodeConfig(raw []byte, target *config) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := uniqueKeys(dec); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("unexpected data after rpcgen configuration")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		if strings.EqualFold(key, "dependencies") {
			return fmt.Errorf("legacy dependencies/placement configuration: remove dependencies, declare profiles with rpc.NewNode, use ordinary local constructors and embed rpc.ServerOnly in server-owned implementations")
		}
		if strings.EqualFold(key, "nodes") {
			return fmt.Errorf("legacy nodes configuration: remove nodes from rpcgen.json and declare profiles with rpc.NewNode in the Go service package")
		}
	}
	dec = json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	return nil
}

var profilePattern = regexp.MustCompile("^[a-z][a-z0-9]*(-[a-z0-9]+)*$")

func buildName(profile string) string {
	out := "BuildNode"
	for part := range strings.SplitSeq(profile, "-") {
		out += strings.ToUpper(part[:1]) + part[1:]
	}
	return out
}

func validateProfiles(nodes map[string]nodeProfile) error {
	names := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		if len(name) > 63 || !profilePattern.MatchString(name) {
			return fmt.Errorf("invalid node profile %q: expected lowercase letters, digits and single hyphens", name)
		}
		ident := buildName(name)
		if prev := names[ident]; prev != "" {
			return fmt.Errorf("node profiles %q and %q have conflicting Go names", prev, name)
		}
		names[ident] = name
		spec := nodes[name]
		if len(spec.Services) == 0 {
			return fmt.Errorf("node profile %q has no services: embed its marker directly in at least one RPC service", name)
		}
		slices.Sort(spec.Services)
		for i, n := range spec.Services {
			if n == "" || n == "Node" || i > 0 && spec.Services[i-1] == n {
				return fmt.Errorf("node profile %q: duplicate, empty or reserved root service %q", name, n)
			}
		}
	}
	return nil
}

func (a *assembly) nodePlan(dst *bytes.Buffer) {
	defaults := ""
	if !a.nodeClient {
		defaults = ", defaults nodehost.ClientDefaults"
	}
	fmt.Fprintf(dst, "\n// NodePlan creates a plan for a managed worker, using a factory for profile.\n// It returns nil if the application does not provide a factory for the profile.\nfunc NodePlan(profile string, build NodeBuilder%s) *nodehost.Plan {\n", defaults)
	dst.WriteString(`
 f := service.NewFactory(profile)
 if f == nil { return nil }
 return &nodehost.Plan{
  Build: func(ctx context.Context) ([]rpc.Service, func() error, error) { return build(ctx,f) },
`)
	if a.closeFactory {
		dst.WriteString("Close: f.Close,\n")
	}
	if a.nodeFlags {
		dst.WriteString("Flags: f.NodeFlags,\n")
	}
	if a.nodeClient {
		dst.WriteString("Client: func(base, profile string, _ []byte) (nodehost.ClientOptions,error) { return f.NodeClient(base,profile) },\n")
	} else if a.nodeServerKey {
		dst.WriteString("Client: defaults(func() ([]byte,error) { return f.NodeServerKey() }),\n")
	} else {
		dst.WriteString("Client: defaults(nil),\n")
	}
	dst.WriteString("}\n}\n")
}

func nodeMain(name string, custom bool) (File, error) {
	standardImport, defaults := "", ""
	if !custom {
		standardImport = fmt.Sprintf("nodeseagull %q", cfg.Library+"/cluster/nodehost/seagull")
		defaults = ", nodeseagull.ManagedClient"
	}
	src := fmt.Sprintf(header+`package main
 import (
  managed %q
  api %q
  %s
 )
 func main() {
   const profile = %q
   managed.Main(api.ApplicationVersion, profile, api.NodePlan(profile, api.%s%s))
 }
 `, cfg.Library+"/cluster/nodehost/managed", cfg.generatedImport+"/server", standardImport, name, buildName(name), defaults)
	code, err := format.Source([]byte(src))
	return File{filepath.Join(cfg.moduleDir, "cmd", "nodes", name, "main.go"), code}, err
}
