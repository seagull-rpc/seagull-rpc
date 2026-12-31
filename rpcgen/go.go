package rpcgen

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
)

type goLanguage struct{}

func (goLanguage) Name() string { return "go" }
func (goLanguage) Runtime(Client) (Runtime, error) {
	return Runtime{Execution: Local, Import: cfg.Library + "/client"}, nil
}
func (goLanguage) Generate(c Client, rt Runtime) ([]File, error) {
	var b bytes.Buffer
	b.WriteString(`
// Client provides typed calls through the current RPC session.
// Calls may run concurrently. Each call uses the session active at its start.
type Client struct {
	conn *rpcclient.Client
}

// New returns a client that uses conn. The caller retains ownership of conn.
func New(conn *rpcclient.Client) *Client {
	return &Client{conn: conn}
}

// GetRole returns the server-confirmed role, or an empty string while disconnected.
func (c *Client) GetRole() rpc.Role { return c.conn.GetRole() }
 `)
	for _, s := range c.Services {
		if s.Direction != FromServer {
			fmt.Fprintf(&b, `
// %[1]sClient provides the %[1]s methods available to this client.
// Obtain it from [Client.%[1]s].
type %[1]sClient struct{ client *Client }

// %[1]s returns a client for the %[1]s service.
func (c *Client) %[1]s() %[1]sClient { return %[1]sClient{c} }
`, s.Name)
		}
		for _, m := range s.Methods {
			if s.Direction != ToServer {
				goReceiver(&b, s, m)
			}
			if s.Direction != FromServer {
				goCall(&b, s, m)
			}
		}
	}
	file := goFile("client", "Package client provides the RPC API selected for "+c.Name+" in clients.json.", &b)
	return []File{{filepath.Join(c.GeneratedDir, "clients", c.Name, "api_gen.go"), file.Bytes()}}, nil
}

func goReceiver(b *bytes.Buffer, s Service, m Method) {
	id := s.Name + m.Name
	q, a := m.Request.Obj().Name(), m.Response.Obj().Name()
	binding, extra := "Bind", ""
	switch m.Stream {
	case Input:
		binding, extra = "BindStream", "io.Reader,"
	case Duplex:
		binding, extra = "BindDuplex", "rpc.Duplex,"
	default:
		if s.Direction == Peer {
			binding = "BindPeer"
		}
	}
	fmt.Fprintf(b, "\n// %[1]sMethod is the RPC name for %[2]s.\nconst %[1]sMethod = %[2]q\n", id, m.Key)
	fmt.Fprintf(b, "\n// Bind%s registers h as the handler for %s on reg.\n", id, m.Key)
	fmt.Fprintf(b, "func Bind%s(reg *rpc.Registry,h interface{%s(rpc.Request,*contracts.%s,%s*contracts.%s) error}){rpc.%s(reg,%sMethod,", id, m.Name, q, extra, a, binding, id)
	if m.Stream == Unary {
		fmt.Fprintf(b, "func(r rpc.Request,q *contracts.%s,a *contracts.%s)error{", q, a)
		if m.Prepare != "" {
			fmt.Fprintf(b, "if err:=steps.%s(contracts.NewClientContext(r.Session),r,q);err!=nil{return err};", m.Prepare)
		}
		fmt.Fprintf(b, "return h.%s(r,q,a)})}\n", m.Name)
	} else {
		fmt.Fprintf(b, "h.%s", m.Name)
		if m.Prepare != "" {
			fmt.Fprintf(b, ",func(r rpc.Request,q *contracts.%s)error{return steps.%s(contracts.NewClientContext(r.Session),r,q)}", q, m.Prepare)
		}
		b.WriteString(")}\n")
	}
}

func goCall(b *bytes.Buffer, s Service, m Method) {
	q, a := m.Request.Obj().Name(), m.Response.Obj().Name()
	args, ret, fail := "", "error", "err"
	peer := s.Direction == Peer
	if m.Stream != Unary || peer {
		args = "ctx context.Context,"
	}
	if peer {
		args += "id string,"
		ret = "(string,error)"
		fail = "\"\",err"
	}
	args += "q *contracts." + q
	if m.Stream == Unary {
		args += ",out *contracts." + a
	} else {
		ret = "(*rpc.TypedStream[contracts." + a + "],error)"
		fail = "nil,err"
	}
	name := m.Name
	if !peer && m.Stream == Unary {
		name += "Context"
		for slices.ContainsFunc(s.Methods, func(other Method) bool { return other.Name == name }) {
			name += "_"
		}
		fmt.Fprintf(b, "\n// %s calls %s with [context.Background].\n// Use [%sClient.%s] to set a deadline or cancel the call.\n", m.Name, m.Key, s.Name, name)
		fmt.Fprintf(b, "func(s %sClient)%s(%s)error{return s.%s(context.Background(),q,out)}\n", s.Name, m.Name, args, name)
		args = "ctx context.Context," + args
	}
	switch {
	case peer && m.Stream == Unary:
		fmt.Fprintf(b, "\n// %s calls %s on peer id and returns the selected route.\n// On success, out holds the reply.\n", name, m.Key)
	case m.Stream == Unary:
		fmt.Fprintf(b, "\n// %s calls %s with q and stores the reply in out.\n// Canceling ctx stops the wait. The server may have already applied the request.\n", name, m.Key)
	default:
		target := ""
		if peer {
			target = " on peer id"
		}
		fmt.Fprintf(b, "\n// %s opens a stream for %s%s. Keep ctx active until the call ends.\n// Call Result to receive the reply or Close to abandon the stream.\n", name, m.Key, target)
	}
	fmt.Fprintf(b, "func(s %sClient)%s(%s)%s{\n", s.Name, name, args, ret)
	fmt.Fprintf(b, "if err:=ctx.Err();err!=nil{return %s};session:=s.client.conn.Session();if session==nil{err:=rpc.ErrEndpointClosed;return %s}\n", fail, fail)
	if !peer && m.Stream == Unary {
		b.WriteString("r,cancel:=session.Endpoint().BeginRequestContext(ctx);defer cancel()\n")
		if m.Prepare != "" {
			fmt.Fprintf(b, "if err:=steps.%s(contracts.NewClientContext(r.Session),r,q);err!=nil{return %s}\n", m.Prepare, fail)
		}
	} else if m.Prepare != "" {
		fmt.Fprintf(b, "if err:=func()error{r,cancel:=session.Endpoint().BeginRequestContext(ctx);defer cancel();return steps.%s(contracts.NewClientContext(r.Session),r,q)}();err!=nil{return %s}\n", m.Prepare, fail)
	}
	switch {
	case peer && m.Stream == Unary:
		fmt.Fprintf(b, "return session.CallPeer(ctx,id,%s%sMethod,q,out)}\n", s.Name, m.Name)
	case peer:
		fmt.Fprintf(b, "p,err:=session.OpenPeerStream(ctx,id,%s%sMethod,q);if err!=nil{return nil,err};return &rpc.TypedStream[contracts.%s]{Stream:p.Stream},nil}\n", s.Name, m.Name, a)
	case m.Stream == Unary:
		fmt.Fprintf(b, "return session.Call(r,%q,q,out)}\n", m.Key)
	default:
		fmt.Fprintf(b, "stream,err:=session.OpenStream(ctx,%q,q);if err!=nil{return nil,err};return &rpc.TypedStream[contracts.%s]{Stream:stream},nil}\n", m.Key, a)
	}
}
