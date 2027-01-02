package integration

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJSONCodecContractValidation(t *testing.T) {
	const incomplete = `
type Amount string
func (Amount) MarshalJSON() ([]byte,error) { return []byte("null"),nil }
func (a Amount) MarshalBinary() ([]byte,error) { return []byte(a),nil }
func (*Amount) UnmarshalBinary([]byte) error { return nil }
`
	const field = "Payload []map[string]*Amount"
	tests := []struct {
		name, want, side string
		nodes, probe     bool
	}{
		{"go-only local response", "Audit.Query response.Payload[][value]", "response", false, false},
		{"go-only node request", "Audit.Query request.Payload[][value]", "request", true, false},
		{"event input", "Inbox.Changed request.Payload[][value]", "event", false, false},
		{"stream response", "Audit.Watch response.Payload[][value]", "stream", false, false},
		{"before driver runtime", "Audit.Query response.Payload[][value]", "response", false, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := compositionFixture(t)
			if !tc.nodes {
				writeFixture(t, dir, "service/nodes.go", "package service\n")
			}
			source, err := os.ReadFile(filepath.Join(dir, "contracts", "types.go"))
			if err != nil {
				t.Fatal(err)
			}
			contracts := string(source)
			switch tc.side {
			case "response":
				contracts = strings.Replace(contracts, "Room, Local int", "Room, Local int; "+field, 1)
			case "request":
				contracts = strings.Replace(contracts, "rpc.Public }", "rpc.Public; "+field+" }", 1)
			case "event":
				config, err := os.ReadFile(filepath.Join(dir, "seagull", "rpcgen.json"))
				if err != nil {
					t.Fatal(err)
				}
				writeFixture(t, dir, "seagull/rpcgen.json", strings.Replace(string(config), "{", `{"clientServices":{"Inbox":"server"},`, 1))
				contracts += "\ntype Notice struct { rpc.Public; " + field + " }; type Inbox interface { Changed(rpc.Request, *Notice, *Response) error }\n"
			case "stream":
				contracts += "\ntype StreamResponse struct { " + field + " }\n"
				writeFixture(t, dir, "service/watch.go", `package service
import ("io"; "fixture/contracts"; "github.com/seagull-rpc/seagull-rpc/rpc")
func (*Audit) Watch(_ rpc.Request, _ *contracts.Request, _ io.Reader, _ *contracts.StreamResponse) error { return nil }
`)
			}
			if tc.probe {
				writeFixture(t, dir, "seagull/clients.json", `{"clients":{"test":"probe"},"services":{},"methods":{}}`)
				writeFixture(t, dir, "cmd/rpcgen/main.go", `package main
import "github.com/seagull-rpc/seagull-rpc/rpcgen"
type probe struct{}
func (probe) Name() string { panic("driver invoked before validation") }
func (probe) Runtime(rpcgen.Client) (rpcgen.Runtime,error) { panic("driver invoked before validation") }
func (probe) Generate(rpcgen.Client,rpcgen.Runtime) ([]rpcgen.File,error) { panic("driver invoked before validation") }
func main() { rpcgen.Main(probe{}) }
`)
			}
			writeFixture(t, dir, "contracts/types.go", contracts+incomplete)
			out, err := fixtureCommand(dir, "run", "./cmd/rpcgen", "-config", "seagull/rpcgen.json")
			if err == nil || !strings.Contains(out, tc.want) || !strings.Contains(out, "fixture/contracts.Amount") ||
				!strings.Contains(out, "add UnmarshalJSON([]byte) error") {
				t.Fatalf("expected shared contract diagnostic at %q, got %v: %s", tc.want, err, out)
			}
		})
	}
}

func TestJSONCodecAcceptsPromotedPointerDecoderAndBinaryOnly(t *testing.T) {
	dir := compositionFixture(t)
	path := filepath.Join(dir, "contracts", "types.go")
	source, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	contracts := strings.Replace(string(source), "Room, Local int", "Room, Local int; Price Amount; Legacy Binary", 1) + `
type Decoder struct{}
func (*Decoder) UnmarshalJSON([]byte) error { return nil }
type Amount struct{ Decoder }
func (Amount) MarshalJSON() ([]byte,error) { return []byte("null"),nil }
type Binary string
func (b Binary) MarshalBinary() ([]byte,error) { return []byte(b),nil }
func (*Binary) UnmarshalBinary([]byte) error { return nil }
`
	writeFixture(t, dir, "contracts/types.go", contracts)
	if out, err := fixtureCommand(dir, "run", "./cmd/rpcgen", "-config", "seagull/rpcgen.json"); err != nil {
		t.Fatalf("generate: %v: %s", err, out)
	}
}

func TestJSONContractFollowsEncoderBoundary(t *testing.T) {
	const inner = `
type Inner string
func (Inner) MarshalJSON() ([]byte,error) { return []byte("null"),nil }
`
	const wrapped = "type Wrapped struct{ Inner Inner }\n"
	for _, tc := range []struct {
		name, declarations, want string
		importMsgpack            bool
	}{
		{"binary pointer encoder", wrapped + `
func (*Wrapped) MarshalBinary() ([]byte,error) { return nil,nil }
func (*Wrapped) UnmarshalBinary([]byte) error { return nil }
`, "", false},
		{"text encoder", wrapped + `
func (Wrapped) MarshalText() ([]byte,error) { return nil,nil }
func (*Wrapped) UnmarshalText([]byte) error { return nil }
`, "", false},
		{"MessagePack marshaler", wrapped + `
func (Wrapped) MarshalMsgpack() ([]byte,error) { return nil,nil }
func (*Wrapped) UnmarshalMsgpack([]byte) error { return nil }
`, "", false},
		{"MessagePack encoder", wrapped + `
func (*Wrapped) EncodeMsgpack(e *msgpack.Encoder) error { return e.EncodeNil() }
func (*Wrapped) DecodeMsgpack(d *msgpack.Decoder) error { return d.DecodeNil() }
`, "", true},
		{"decoder only", wrapped + `
func (*Wrapped) UnmarshalBinary([]byte) error { return nil }
`, "response.Payload.Inner: fixture/contracts.Inner", false},
		{"wrong encoder signature", wrapped + `
func (Wrapped) MarshalBinary(int) ([]byte,error) { return nil,nil }
func (Wrapped) EncodeMsgpack(*int) error { return nil }
`, "response.Payload.Inner: fixture/contracts.Inner", false},
		{"incomplete JSON overrides binary", wrapped + `
func (Wrapped) MarshalJSON() ([]byte,error) { return []byte("null"),nil }
func (Wrapped) MarshalBinary() ([]byte,error) { return nil,nil }
func (*Wrapped) UnmarshalBinary([]byte) error { return nil }
`, "response.Payload: fixture/contracts.Wrapped", false},
		{"explicit inline bypasses embedded encoder",
			"type Embedded struct{ Inner Inner }\n" +
				"func (Embedded) MarshalBinary() ([]byte,error) { return nil,nil }\n" +
				"type Wrapped struct{ Embedded `msgpack:\",inline\"` }\n" +
				"func (Wrapped) MarshalBinary(int) ([]byte,error) { return nil,nil }\n",
			"response.Payload.Embedded.Inner: fixture/contracts.Inner", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := compositionFixture(t)
			path := filepath.Join(dir, "contracts", "types.go")
			source, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			contracts := strings.Replace(string(source), "Room, Local int", "Room, Local int; Payload Wrapped", 1)
			if tc.importMsgpack {
				contracts = strings.Replace(contracts, "package contracts", "package contracts\nimport \"github.com/vmihailenco/msgpack/v5\"", 1)
			}
			writeFixture(t, dir, "contracts/types.go", contracts+inner+tc.declarations)
			out, err := fixtureCommand(dir, "run", "./cmd/rpcgen", "-config", "seagull/rpcgen.json")
			if tc.want == "" {
				if err != nil {
					t.Fatalf("generate with custom encoder: %v: %s", err, out)
				}
			} else if err == nil || !strings.Contains(out, tc.want) || !strings.Contains(out, "add UnmarshalJSON") {
				t.Fatalf("expected %q and a missing decoder diagnostic, got %v: %s", tc.want, err, out)
			}
		})
	}
}
