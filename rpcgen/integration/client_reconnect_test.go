package integration

import "testing"

func TestGeneratedClientReconnect(t *testing.T) {
	dir := compositionFixture(t)
	writeFixture(t, dir, "seagull/clients.json", `{"clients":{"native":"go"},"services":{"Chat":["native"]},"methods":{}}`)
	writeFixture(t, dir, "contracts/types.go", `package contracts
import "github.com/v-grabko1999/seagull-rpc/rpc"
type ClientContext struct { Session *rpc.Session }
func NewClientContext(s *rpc.Session) *ClientContext { return &ClientContext{Session:s} }
var Hook func()
type Request struct { rpc.Public; Seen string }
func (q *Request) ClientMiddleware(r rpc.Request, c *ClientContext) error {
 if c.Session != r.Session { panic("different sessions") }
 q.Seen = c.Session.Get("marker"); if Hook!=nil { Hook() }; return nil
}
type Response struct { Room, Local int }
`)
	writeFixture(t, dir, "service/stream.go", `package service
import ("io"; "fixture/contracts"; "github.com/v-grabko1999/seagull-rpc/rpc")
func (*Chat) Stream(_ rpc.Request, _ *contracts.Request, src io.Reader, out *contracts.Response) error { n,err:=io.Copy(io.Discard,src);out.Room=int(n);return err }
`)
	writeFixture(t, dir, "runtimecheck/reconnect_test.go", `package runtimecheck
import (
	"context"
	"crypto/ed25519"
	"errors"
	"fixture/contracts"
	api "fixture/generated/clients/native"
	"io"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)
func TestGeneratedReconnectSession(t *testing.T) {
 pub,key,err:=ed25519.GenerateKey(nil); if err!=nil {t.Fatal(err)}
 link:=seagull.NewServer(seagull.ServerConfig{SignPriv:key,KeyID:"test"})
 host:=httptest.NewServer(link.Handle()); defer host.Close()
 reg:=rpc.NewRegistry()
 rpc.Bind(reg,"Chat.Query",func(_ rpc.Request,q *contracts.Request,a *contracts.Response)error { if q.Seen=="first" {a.Room=1}; if q.Seen=="second" {a.Room=2};return nil })
 rpc.BindStream(reg,"Chat.Stream",func(_ rpc.Request,q *contracts.Request,src io.Reader,a *contracts.Response)error {if q.Seen!="second" {return errors.New("wrong session")};n,err:=io.Copy(io.Discard,src);a.Room=int(n);return err})
 srv,err:=server.New(nil,link); if err!=nil {t.Fatal(err)}; defer srv.Close()
 var count atomic.Int32
 ready:=make(chan error,2)
 err=srv.Start(t.Context(),server.Config{Registry:reg,Authorize:func(context.Context,[]byte)(server.Authorization,error){return server.Authorization{},nil},OnSession:func(s *server.Session){v:="first";if count.Add(1)>1 {v="second"};ready<-s.Endpoint().State().Set(t.Context(),"marker",v)}});if err!=nil {t.Fatal(err)}
 conn,err:=client.New(seagull.NewClient(seagull.ClientConfig{URL:"ws"+strings.TrimPrefix(host.URL,"http"),Upgrade:"ws",KeyID:"test",SignPub:pub}));if err!=nil {t.Fatal(err)};defer conn.Close()
 c:=api.New(conn)
 if err:=c.Chat().Query(&contracts.Request{},&contracts.Response{});!errors.Is(err,rpc.ErrEndpointClosed){t.Fatalf("before start: %v",err)}
 if _,err:=c.Chat().Stream(t.Context(),&contracts.Request{});!errors.Is(err,rpc.ErrEndpointClosed){t.Fatalf("stream before start: %v",err)}
 if err:=conn.Start(t.Context(),client.Config{});err!=nil {t.Fatal(err)};if err:=<-ready;err!=nil {t.Fatal(err)}
 check:=func(want int){t.Helper();var got contracts.Response;if err:=c.Chat().Query(&contracts.Request{},&got);err!=nil||got.Room!=want {t.Fatalf("got %+v, err %v; want %d",got,err,want)}}
 check(1)
 if err:=conn.Session().Close();err!=nil {t.Fatal(err)}
 if err:=conn.Reconnect(t.Context());err!=nil {t.Fatal(err)};if err:=<-ready;err!=nil {t.Fatal(err)}
 check(2)
 contracts.Hook=func(){if err:=conn.Session().Close();err!=nil {t.Fatal(err)};if err:=conn.Reconnect(t.Context());err!=nil {t.Fatal(err)};if err:=<-ready;err!=nil {t.Fatal(err)}}
 err=c.Chat().Query(&contracts.Request{},&contracts.Response{})
 contracts.Hook=nil
 if err==nil {t.Fatal("call unexpectedly moved to the new session")}
 check(2)
 stream,err:=c.Chat().Stream(t.Context(),&contracts.Request{});if err!=nil {t.Fatal(err)}
 if _,err=stream.Write([]byte("stream"));err!=nil {t.Fatal(err)}
 result,err:=stream.Result();if err!=nil||result.Room!=6 {t.Fatalf("stream: %+v, %v",result,err)}
}
`)
	for _, args := range [][]string{{"get", "github.com/v-grabko1999/seagull-rpc/rpcgen@v0.0.0"}, {"tool", "rpcgen", "-config", "seagull/rpcgen.json"}, {"test", "-race", "./runtimecheck", "-run", "^TestGeneratedReconnectSession$", "-count=1"}} {
		if output, err := fixtureCommand(dir, args...); err != nil {
			t.Fatalf("go %v: %v\n%s", args, err, output)
		}
	}
}
