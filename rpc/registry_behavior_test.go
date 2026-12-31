package rpc_test

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Generic reply parsing
type LowLevelReply struct {
	Id     uint64          `json:"id,string"`
	Result json.RawMessage `json:"result"`
	Error  *rpc.Error      `json:"error"`
}

type WordLengthRequest struct {
	Word string
}

type WordLengthReply struct {
	Length int
}

type WordLength_LowLevelReply struct {
	Id     uint64          `json:"id,string"`
	Result WordLengthReply `json:"result"`
	Error  *rpc.Error      `json:"error"`
}

type WordLength struct{}

func (_ WordLength) Len(_ rpc.Request, request *WordLengthRequest, reply *WordLengthReply) error {
	reply.Length = len(request.Word)
	return nil
}

func makeRegistry() *rpc.Registry {
	r := rpc.NewRegistry()
	rpc.Bind(r, "WordLength.Len", (WordLength{}).Len)
	return r
}

const PALINDROME = `{"id": "42", "fn": "WordLength.Len", "args": {"Word": "saippuakauppias"}}` + "\n"

func TestServerSimple(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	registry := makeRegistry()
	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	io.WriteString(c, PALINDROME)

	var reply WordLength_LowLevelReply
	dec := json.NewDecoder(c)
	if err := dec.Decode(&reply); err != nil && err != io.EOF {
		t.Fatalf("decode failed: %s", err)
	}
	t.Logf("reply msg: %#v", reply)
	if reply.Error != nil {
		t.Fatalf("unexpected error response: %v", reply.Error)
	}
	if reply.Result.Length != 15 {
		t.Fatalf("got wrong answer: %v", reply.Result.Length)
	}

	c.Close()

	err := <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from ServeCodec: %v", err)
	}
}

func TestClient(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	registry := makeRegistry()
	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	client := rpc.NewEndpoint(newTestJSONCodec(c), nil)
	client_err := make(chan error)
	go func() {
		client_err <- client.Serve()
	}()

	// Synchronous calls
	args := &WordLengthRequest{"xyzzy"}
	reply := &WordLengthReply{}
	err := client.Call("WordLength.Len", args, reply)
	if err != nil {
		t.Errorf("unexpected error from call: %v", err.Error())
	}
	if reply.Length != 5 {
		t.Fatalf("got wrong answer: %v", reply.Length)
	}

	c.Close()

	err = <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from peer ServeCodec: %v", err)
	}

	err = <-client_err
	if err != io.ErrClosedPipe {
		t.Fatalf("unexpected error from local ServeCodec: %v", err)
	}
}

func TestClientNilResult(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	registry := makeRegistry()
	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	client := rpc.NewEndpoint(newTestJSONCodec(c), nil)
	client_err := make(chan error)
	go func() {
		client_err <- client.Serve()
	}()

	// Synchronous calls
	args := &WordLengthRequest{"xyzzy"}
	err := client.Call("WordLength.Len", args, nil)
	if err != nil {
		t.Errorf("unexpected error from call: %v", err.Error())
	}

	c.Close()

	err = <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from peer ServeCodec: %v", err)
	}

	err = <-client_err
	if err != io.ErrClosedPipe {
		t.Fatalf("unexpected error from local ServeCodec: %v", err)
	}
}

type EndpointPeer struct {
	seen *rpc.Endpoint
}

type nothing struct{}

func (e *EndpointPeer) Poke(req rpc.Request, request *nothing, reply *nothing) error {
	endpoint := req.Endpoint

	if e.seen != nil {
		panic("poke called twice")
	}
	e.seen = endpoint
	return nil
}

func TestServerEndpointArg(t *testing.T) {
	peer := &EndpointPeer{}
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "EndpointPeer.Poke", (peer).Poke)

	c, s := net.Pipe()
	defer c.Close()

	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	io.WriteString(c, `{"id":"42","fn":"EndpointPeer.Poke","args":{}}`)

	var reply LowLevelReply
	dec := json.NewDecoder(c)
	if err := dec.Decode(&reply); err != nil && err != io.EOF {
		t.Fatalf("decode failed: %s", err)
	}
	t.Logf("reply msg: %#v", reply)
	if reply.Error != nil {
		t.Fatalf("unexpected error response: %v", reply.Error)
	}
	c.Close()

	err := <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from ServeCodec: %v", err)
	}

	if peer.seen == nil {
		t.Fatalf("peer never saw a rpc.Endpoint")
	}
}

type Failing struct{}

func (_ Failing) Fail(_ rpc.Request, request *nothing, reply *nothing) error {
	return errors.New("intentional")
}

func TestServerError(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Failing.Fail", (Failing{}).Fail)
	mapped := make(chan struct {
		function string
		args     any
		err      error
	}, 1)
	registry.SetErrorMapper(func(function string, args any, err error) error {
		mapped <- struct {
			function string
			args     any
			err      error
		}{function: function, args: args, err: err}
		return errors.New("mapped intentional")
	})
	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	const REQ = `{"id": "42", "fn": "Failing.Fail", "args": {}}` + "\n"
	io.WriteString(c, REQ)

	var reply LowLevelReply
	dec := json.NewDecoder(c)
	if err := dec.Decode(&reply); err != nil && err != io.EOF {
		t.Fatalf("decode failed: %s", err)
	}
	t.Logf("reply msg: %#v", reply)
	if reply.Error == nil {
		t.Fatalf("expected an error")
	}
	if g, e := reply.Error.Msg, "mapped intentional"; g != e {
		t.Fatalf("unexpected error response: %q != %q", g, e)
	}
	if reply.Result != nil {
		t.Fatalf("got unexpected result: %v", reply.Result)
	}
	observation := <-mapped
	if observation.function != "Failing.Fail" || observation.err == nil || observation.err.Error() != "intentional" {
		t.Fatalf("error mapper received the wrong call: %#v", observation)
	}
	if _, ok := observation.args.(*nothing); !ok {
		t.Fatalf("error mapper received request type %T", observation.args)
	}

	c.Close()

	err := <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from ServeCodec: %v", err)
	}
}

func TestUnmarshalArgsError(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "WordLength.Len", (WordLength{}).Len)
	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	const REQ = `{"id": "42", "fn": "WordLength.Len", "args": "evil"}` + "\n"
	io.WriteString(c, REQ)

	var reply LowLevelReply
	dec := json.NewDecoder(c)
	if err := dec.Decode(&reply); err != nil && err != io.EOF {
		t.Fatalf("decode failed: %s", err)
	}
	t.Logf("reply msg: %#v", reply)
	if reply.Error == nil {
		t.Fatalf("expected an error")
	}
	if reply.Result != nil {
		t.Fatalf("got unexpected result: %v", reply.Result)
	}

	c.Close()

	err := <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from ServeCodec: %v", err)
	}
}

func TestDuplicateRegistration(t *testing.T) {
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "WordLength.Len", WordLength{}.Len)
	defer func() {
		if recover() == nil {
			t.Fatal("accepted duplicate registration")
		}
	}()
	rpc.Bind(registry, "WordLength.Len", WordLength{}.Len)
}

type ScalarRequest struct{}

func (ScalarRequest) Scalar(_ rpc.Request, args *int, reply *int) error {
	*reply = *args
	return nil
}

func TestScalarRequest(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ScalarRequest.Scalar", (ScalarRequest{}).Scalar)
	server := rpc.NewEndpoint(newTestJSONCodec(s), registry)
	server_err := make(chan error)
	go func() {
		server_err <- server.Serve()
	}()

	io.WriteString(c, `{"id": "42", "fn": "ScalarRequest.Scalar", "args": 13}`+"\n")

	var reply LowLevelReply
	dec := json.NewDecoder(c)
	if err := dec.Decode(&reply); err != nil && err != io.EOF {
		t.Fatalf("decode failed: %s", err)
	}
	t.Logf("reply msg: %#v", reply)
	if reply.Error != nil {
		t.Fatalf("unexpected error response: %v", reply.Error)
	}
	if string(reply.Result) != `13` {
		t.Fatalf("got wrong answer: %v", reply.Result)
	}

	c.Close()

	err := <-server_err
	if err != io.EOF {
		t.Fatalf("unexpected error from ServeCodec: %v", err)
	}
}

type exampleAddArgs struct {
	A int
	B int
}

type exampleArithmetic struct{}

func (exampleArithmetic) Add(_ rpc.Request, args *exampleAddArgs, reply *int) error {
	*reply = args.A + args.B
	return nil
}

func TestArithmeticOverPipe(t *testing.T) {
	serverConn, clientConn := net.Pipe()

	registry := rpc.NewRegistry()
	rpc.Bind(registry, "exampleArithmetic.Add", (exampleArithmetic{}).Add)
	server := rpc.NewEndpoint(newTestJSONCodec(serverConn), registry)
	client := rpc.NewEndpoint(newTestJSONCodec(clientConn), nil)
	defer server.Close()
	defer client.Close()

	go server.Serve()
	go client.Serve()

	var sum int
	err := client.Call("exampleArithmetic.Add", &exampleAddArgs{A: 2, B: 3}, &sum)
	if err != nil {
		t.Fatal(err)
	}
	if sum != 5 {
		t.Fatalf("sum = %d, want 5", sum)
	}
}

func TestRegistryMethodNames(t *testing.T) {
	r := rpc.NewRegistry()
	for _, name := range []string{"Words.Size", "Words.Len", "Notes.Size"} {
		rpc.Bind(r, name, (WordLength{}).Len)
	}
	want := []string{"Notes.Size", "Words.Len", "Words.Size"}
	got := r.MethodNames()
	if !slices.Equal(got, want) {
		t.Fatalf("MethodNames() = %q, want %q", got, want)
	}
	got[0] = "Other"
	if names := r.MethodNames(); !slices.Equal(names, want) {
		t.Errorf("modified slice changed the registry: %q", names)
	}
}
