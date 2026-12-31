package packet_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	. "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type countedEvent struct {
	calls atomic.Int64
	data  []byte
	err   error
}

func (e *countedEvent) MarshalMsgpack() ([]byte, error) {
	e.calls.Add(1)
	if e.err != nil {
		return nil, e.err
	}
	return msgpack.Marshal(e.data)
}

func oneEvent() *broadcast.Body {
	return &broadcast.Body{Items: []*broadcast.Item{new(broadcast.Item)}}
}

func TestConcurrentBroadcastUsesOneBodyPerProfile(t *testing.T) {
	dictionary, err := os.ReadFile("../../protocol/testdata/v5/seagull.dict")
	if err != nil {
		t.Fatal(err)
	}
	sameID := bytes.Clone(dictionary)
	sameID[len(sameID)-1] ^= 1
	var totals observe.Totals
	scope := &observe.Scope{Side: "server", Totals: &totals}
	event := &countedEvent{data: bytes.Repeat([]byte("Group message "), 512)}
	body := oneEvent()
	const n = 128
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		c, err := compress.New([][]byte{nil, nil, dictionary, sameID}[i%4])
		if err != nil {
			t.Fatal(err)
		}
		if i%4 == 0 {
			c.Close()
			c = compress.PlainCodec()
		}
		wg.Go(func() {
			defer c.Close()
			m := &rpc.Message{ID: 1<<55 + uint64(i), Func: "Inbox.Event", Args: event, Broadcast: body,
				TraceParent: fmt.Sprintf("parent-%d", i), TraceState: fmt.Sprintf("vendor=%d", i),
				BudgetUS: int64(i) - 1, Timing: &observe.Frame{Scope: scope, Flow: observe.Outgoing}}
			<-start
			frame, err := MarshalWithCompression(m, c)
			if err != nil {
				t.Error(err)
				return
			}
			header, content, err := splitBroadcast(frame, limits.Message)
			if err != nil || header[0] != broadcastMarker || (content[0] == 1) != c.Enabled() {
				t.Errorf("unexpected profile %d: %v", i, err)
				return
			}
			var got rpc.Message
			if err := UnmarshalLimitWithCompression(frame, &got, limits.Message, c); err != nil {
				t.Error(err)
				return
			}
			if got.Broadcast != nil || m.ID != got.ID || m.TraceParent != got.TraceParent || m.TraceState != got.TraceState || m.BudgetUS != got.BudgetUS || m.Func != got.Func {
				t.Errorf("cross-recipient metadata %d", i)
			}
			var data []byte
			if err := UnmarshalArgs(&got, &data); err != nil || !bytes.Equal(data, event.data) {
				t.Errorf("payload %d: %v", i, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if event.calls.Load() != 1 {
		t.Errorf("serialized %d times", event.calls.Load())
	}
	stages := make(map[string]uint64)
	for _, stage := range totals.Snapshot() {
		stages[stage.Stage] += stage.Count
	}
	for name, want := range map[string]uint64{"encode": 1, "broadcast.item": 1, "compress": 3, "compress.off": 1, "broadcast.reuse": n - 4, "broadcast.header": n} {
		if stages[name] != want {
			t.Errorf("%s: got %d, want %d", name, stages[name], want)
		}
	}
}

func TestOverlappingBatchesReuseTypedItems(t *testing.T) {
	a, b := oneEvent(), oneEvent()
	x := &countedEvent{data: []byte{0, 0xc0, 0x81, 0xff}}
	y := &countedEvent{data: []byte{3, 2, 1}}
	for _, order := range [][]int{{0, 1}, {1, 0}, {0}, {1}} {
		request := rpc.BatchRequest{OrderedEvents: true}
		content := &broadcast.Body{}
		var originals []*countedEvent
		for _, i := range order {
			value := []*countedEvent{x, y}[i]
			item := []*broadcast.Body{a, b}[i]
			originals = append(originals, value)
			request.Calls = append(request.Calls, rpc.BatchOperation{Method: "Client.Event", Args: value})
			content.Items = append(content.Items, item.Items[0])
		}
		m := &rpc.Message{ID: 4, Func: rpc.BatchFunction, Args: request, Broadcast: content}
		if len(order) == 1 {
			m.Func = "Client.Event"
			m.Args = originals[0]
		}
		frame, err := Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var got rpc.Message
		if err := Unmarshal(frame, &got); err != nil {
			t.Fatal(err)
		}
		var args []any
		if len(order) == 1 {
			args = []any{got.Args}
		} else {
			var decoded rpc.BatchRequest
			if err := UnmarshalArgs(&got, &decoded); err != nil || !decoded.OrderedEvents {
				t.Fatalf("batch: %v", err)
			}
			for _, op := range decoded.Calls {
				args = append(args, op.Args)
			}
		}
		if len(args) != len(order) {
			t.Fatalf("event count: %d", len(args))
		}
		for i, value := range args {
			var decoded []byte
			if err := UnmarshalArgs(&rpc.Message{Func: "Client.Event", Args: value}, &decoded); err != nil || !bytes.Equal(decoded, originals[i].data) {
				t.Fatalf("wrong event %v/%d: %v", order, i, err)
			}
		}
	}
	if x.calls.Load() != 1 || y.calls.Load() != 1 {
		t.Fatal("an overlapping item was encoded again")
	}
}

func TestBroadcastEncodingErrorIsSharedAndScoped(t *testing.T) {
	cause := errors.New("no data")
	bad := &countedEvent{err: cause}
	m := &rpc.Message{ID: 1, Func: "Events.Bad", Args: bad, Broadcast: oneEvent()}
	for range 25 {
		if _, err := Marshal(m); !errors.Is(err, cause) {
			t.Fatalf("error: %v", err)
		}
	}
	if bad.calls.Load() != 1 {
		t.Fatal("repeated serialization after failure")
	}
	bad.err = nil
	m.Broadcast = oneEvent()
	if _, err := Marshal(m); err != nil {
		t.Fatal(err)
	}
}

func TestRejectMalformedBroadcastEnvelope(t *testing.T) {
	plain := compress.PlainCodec()
	defer plain.Close()
	m := &rpc.Message{ID: 42, Func: "Inbox.Image", Args: strings.Repeat("abc", 2048), Broadcast: oneEvent()}
	valid, err := Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var out rpc.Message
	if err := UnmarshalLimitWithCompression(valid, &out, limits.Message, plain); err == nil {
		t.Fatal("compressed body accepted when disabled")
	}
	if err := UnmarshalLimit(valid, &out, 256); err == nil {
		t.Fatal("uncompressed size limit ignored")
	}
	for i := 0; i <= prefixSize+1; i++ {
		if err := Unmarshal(valid[:i], &out); err == nil {
			t.Fatalf("truncated at %d", i)
		}
	}
	for _, offset := range []int{1, 17, 19} {
		altered := bytes.Clone(valid)
		if offset == 1 {
			clear(altered[1:9])
		} else {
			binary.BigEndian.PutUint16(altered[offset:], 513)
		}
		if err := Unmarshal(altered, &out); err == nil {
			t.Fatalf("invalid field at %d", offset)
		}
	}
	for _, w := range []wireMessage{
		{}, {Func: "Inbox.Event", ID: 1}, {Func: "Inbox.Event", StreamID: 123}, {Func: "_seagull.control.ready"},
		{Func: "Inbox.Event", BudgetUS: 3}, {Func: "Inbox.Event", TraceState: "vendor=1"},
		{Func: "Inbox.Event", Result: msgpack.RawMessage{1}}, {Func: "Inbox.Event", Error: &rpc.Error{Msg: "bad"}},
	} {
		raw, err := msgpack.Marshal(w)
		if err != nil {
			t.Fatal(err)
		}
		frame := append(bytes.Clone(valid[:prefixSize]), 0)
		if err := Unmarshal(append(frame, raw...), &out); err == nil {
			t.Fatalf("accepted conflicting body %+v", w)
		}
	}
	m.TraceParent = strings.Repeat("x", traceLimit+1)
	if _, err := Marshal(m); err == nil {
		t.Fatal("unbounded trace metadata")
	}
}

const (
	broadcastMarker = 2
	prefixSize      = 21
	traceLimit      = 512
)

type wireMessage struct {
	ID          uint64             `msgpack:"id,omitempty"`
	Func        string             `msgpack:"fn,omitempty"`
	Args        msgpack.RawMessage `msgpack:"args,omitempty"`
	Result      msgpack.RawMessage `msgpack:"result,omitempty"`
	TraceParent string             `msgpack:"traceparent,omitempty"`
	TraceState  string             `msgpack:"tracestate,omitempty"`
	BudgetUS    int64              `msgpack:"budget_us,omitempty"`
	StreamID    uint64             `msgpack:"stream_id,omitempty"`
	Error       *rpc.Error         `msgpack:"error"`
}

func splitBroadcast(frame []byte, limit int) ([]byte, []byte, error) {
	if len(frame) < prefixSize {
		return nil, nil, errors.New("short")
	}
	n := prefixSize + int(binary.BigEndian.Uint16(frame[17:])) + int(binary.BigEndian.Uint16(frame[19:]))
	if n >= len(frame) || len(frame) > limit+1 {
		return nil, nil, errors.New("size")
	}
	return frame[:n], frame[n:], nil
}
