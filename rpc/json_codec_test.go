package rpc_test

import (
	"encoding/json"
	"errors"
	"io"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type testJSONCodec struct {
	dec     *json.Decoder
	sending sync.Mutex
	enc     *json.Encoder
	closer  io.Closer
}

// jsonMessage keeps Args and Result as RawMessage to avoid decoding them into
// map[string]interface{}.
type jsonMessage struct {
	ID     uint64          `json:"id,string,omitempty"`
	Func   string          `json:"fn,omitempty"`
	Args   json.RawMessage `json:"args,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpc.Error      `json:"error,omitempty"`
}

func (c *testJSONCodec) ReadMessage(msg *rpc.Message) error {
	var jm jsonMessage
	err := c.dec.Decode(&jm)
	if err != nil {
		return err
	}
	msg.ID = jm.ID
	msg.Func = jm.Func
	msg.Args = jm.Args
	msg.Result = jm.Result
	msg.Error = jm.Error
	return nil
}

func (c *testJSONCodec) WriteMessage(msg *rpc.Message) error {
	c.sending.Lock()
	defer c.sending.Unlock()
	return c.enc.Encode(msg)
}

func (c *testJSONCodec) Close() error {
	return c.closer.Close()
}

func (c *testJSONCodec) UnmarshalArgs(msg *rpc.Message, args interface{}) error {
	raw := msg.Args.(json.RawMessage)
	if raw == nil {
		return nil
	}
	err := json.Unmarshal(raw, args)
	return err
}

func (c *testJSONCodec) UnmarshalResult(msg *rpc.Message, result interface{}) error {
	raw := msg.Result.(json.RawMessage)
	if raw == nil {
		return errors.New("seagull.jsonmsg response must set result")
	}
	err := json.Unmarshal(raw, result)
	return err
}

// newTestJSONCodec provides a JSON fixture for dispatcher tests. Closing the codec
// closes conn.
func newTestJSONCodec(conn io.ReadWriteCloser) *testJSONCodec {
	c := &testJSONCodec{
		dec:    json.NewDecoder(conn),
		enc:    json.NewEncoder(conn),
		closer: conn,
	}
	return c
}
