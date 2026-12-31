package serialization_test

import (
	"fmt"

	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
)

func ExampleEnvelope_ApplyTo() {
	format := messagepack.Serializer{}
	type Query struct{ ID int }
	req := rpc.Message{ID: 4, Func: "Notes.Get", Args: Query{ID: 12}}
	data, err := format.Marshal(serialization.EnvelopeFromMessage(&req))
	if err != nil {
		panic(err)
	}

	envelope, err := format.Unmarshal(data)
	if err != nil {
		panic(err)
	}
	var msg rpc.Message
	envelope.ApplyTo(&msg)
	var q Query
	if err := format.UnmarshalArgs(&msg, &q); err != nil {
		panic(err)
	}
	fmt.Println(msg.Func, msg.ID, q.ID)
	// Output: Notes.Get 4 12
}
