package jsoncodec_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/packet"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
)

type pipeCodec struct {
	net.Conn
	mu     sync.Mutex
	format jsoncodec.Serializer
}

func (c *pipeCodec) ReadMessage(m *rpc.Message) error {
	var n uint32
	if e := binary.Read(c.Conn, binary.BigEndian, &n); e != nil {
		return e
	}
	if n > 1<<20 {
		return io.ErrShortBuffer
	}
	b := make([]byte, n)
	if _, e := io.ReadFull(c.Conn, b); e != nil {
		return e
	}
	envelope, err := c.format.Unmarshal(b)
	if err != nil {
		return err
	}
	envelope.ApplyTo(m)
	return nil
}
func (c *pipeCodec) WriteMessage(m *rpc.Message) error {
	b, e := c.format.Marshal(serialization.EnvelopeFromMessage(m))
	if e != nil {
		return e
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e = binary.Write(c.Conn, binary.BigEndian, uint32(len(b))); e != nil {
		return e
	}
	_, e = c.Conn.Write(b)
	return e
}
func (c *pipeCodec) UnmarshalArgs(m *rpc.Message, v any) error { return c.format.UnmarshalArgs(m, v) }
func (c *pipeCodec) UnmarshalResult(m *rpc.Message, v any) error {
	return c.format.UnmarshalResult(m, v)
}

type values struct {
	Number uint64
	Data   []byte
}

func TestRPCBatchRoundTrip(t *testing.T) {
	a, b := net.Pipe()
	reg := rpc.NewRegistry()
	rpc.Bind(reg, "Echo.Value", func(_ rpc.Request, q *values, out *values) error { *out = *q; return nil })
	server := rpc.NewEndpoint(&pipeCodec{Conn: a}, reg)
	client := rpc.NewEndpoint(&pipeCodec{Conn: b}, nil)
	done := make(chan struct{}, 2)
	go func() { _ = server.Serve(); done <- struct{}{} }()
	go func() { _ = client.Serve(); done <- struct{}{} }()
	defer func() { _ = client.Close(); _ = server.Close(); <-done; <-done }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	want := values{Number: 9007199254740993, Data: []byte{0, 128, 255}}
	var out values
	failures, err := client.CallBatchContext(ctx, []rpc.BatchCall{{Method: "Echo.Value", Args: want, Reply: &out}})
	if err != nil || len(failures) != 1 || failures[0] != nil {
		t.Fatalf("batch: %v %v", failures, err)
	}
	if out.Number != want.Number || string(out.Data) != string(want.Data) {
		t.Fatalf("got %+v want %+v", out, want)
	}
}

func TestRPCStreamRoundTrip(t *testing.T) {
	a, b := net.Pipe()
	serverCodec := &pipeCodec{Conn: a}
	clientCodec := &pipeCodec{Conn: b}
	reg := rpc.NewRegistry()
	rpc.BindStream(reg, "Echo.Stream", func(_ rpc.Request, q *values, input io.Reader, out *values) error {
		data, e := io.ReadAll(input)
		if e != nil {
			return e
		}
		out.Number = q.Number
		out.Data = data
		return nil
	})
	endpoint := rpc.NewEndpoint(serverCodec, reg)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		var first rpc.Message
		if serverCodec.ReadMessage(&first) == nil {
			endpoint.ServeStream(serverCodec, &first)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	defer serverCodec.Close()
	defer clientCodec.Close()
	stream, e := rpc.OpenStream(ctx, rpc.Lane{Codec: clientCodec, Release: func(bool) { _ = clientCodec.Close() }}, "Echo.Stream", values{Number: 9007199254740993})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = stream.Write([]byte{0, 128, 255}); e != nil {
		t.Fatal(e)
	}
	if e = stream.CloseWrite(); e != nil {
		t.Fatal(e)
	}
	var result values
	if e = stream.Result(&result); e != nil {
		t.Fatal(e)
	}
	if result.Number != 9007199254740993 || string(result.Data) != string([]byte{0, 128, 255}) {
		t.Fatal(result)
	}
	<-finished
}

func TestBroadcastAndControlPayload(t *testing.T) {
	format := jsoncodec.Serializer{}
	c := compress.PlainCodec()
	defer c.Close()
	want := values{Number: 9007199254740993, Data: []byte{0, 128, 255}}
	m := rpc.Message{ID: 7, Func: "Notify.Event", Args: want, Broadcast: &broadcast.Body{Items: []*broadcast.Item{new(broadcast.Item)}}}
	p, b, e := packet.MarshalParts(&m, format, c)
	if e != nil {
		t.Fatal(e)
	}
	var received rpc.Message
	if e = packet.Unmarshal(append(p, b...), &received, 1<<20, format, c); e != nil {
		t.Fatal(e)
	}
	var got values
	if e = format.UnmarshalArgs(&received, &got); e != nil || got.Number != want.Number || string(got.Data) != string(want.Data) {
		t.Fatalf("broadcast %+v %v", got, e)
	}
	control := protocol.UploadChunk{ID: "file", Generation: 9007199254740993, Data: want.Data}
	m = rpc.Message{ID: 1, Func: "_seagull.control.file.chunk", Args: control}
	p, b, e = packet.MarshalParts(&m, format, c)
	if e != nil {
		t.Fatal(e)
	}
	received = rpc.Message{}
	if e = packet.Unmarshal(append(p, b...), &received, 1<<20, format, c); e != nil {
		t.Fatal(e)
	}
	var out protocol.UploadChunk
	if e = format.UnmarshalArgs(&received, &out); e != nil || out.Generation != control.Generation || string(out.Data) != string(control.Data) {
		t.Fatalf("control %+v %v", out, e)
	}
}

func TestOrderedBroadcastBatchPreservesValues(t *testing.T) {
	format := jsoncodec.Serializer{}
	c := compress.PlainCodec()
	defer c.Close()
	want := values{Number: 9007199254740993, Data: []byte{0, 128, 255}}
	m := rpc.Message{ID: 7, Func: rpc.BatchFunction, Args: rpc.BatchRequest{OrderedEvents: true, Calls: []rpc.BatchOperation{{Method: "Notify.Event", Args: want}, {Method: "Notify.Event", Args: want}}}, Broadcast: &broadcast.Body{Items: []*broadcast.Item{new(broadcast.Item), new(broadcast.Item)}}}
	p, b, e := packet.MarshalParts(&m, format, c)
	if e != nil {
		t.Fatal(e)
	}
	var got rpc.Message
	if e = packet.Unmarshal(append(p, b...), &got, 1<<20, format, c); e != nil {
		t.Fatal(e)
	}
	var batch rpc.BatchRequest
	if e = format.UnmarshalArgs(&got, &batch); e != nil || !batch.OrderedEvents || len(batch.Calls) != 2 {
		t.Fatalf("batch %+v %v", batch, e)
	}
	for _, op := range batch.Calls {
		var result values
		if e = format.UnmarshalArgs(&rpc.Message{Args: op.Args}, &result); e != nil || result.Number != want.Number || string(result.Data) != string(want.Data) {
			t.Fatalf("result %+v %v", result, e)
		}
	}
}
