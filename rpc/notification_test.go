package rpc

import "testing"

// TestEndpointNotificationResponseSuppressed checks every untagged request outcome
// through the normal send path.
func TestEndpointNotificationResponseSuppressed(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	endpoint := NewEndpoint(codec, nil)
	defer endpoint.Close()
	for _, message := range []Message{
		{Result: &struct{}{}},
		{Error: &Error{Msg: "notification error"}},
	} {
		if err := endpoint.send(&message); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case reply := <-codec.writes:
		t.Fatalf("notification received an untagged reply: %#v", reply)
	default:
	}
	tagged := Message{ID: 1, Result: &struct{}{}}
	if err := endpoint.send(&tagged); err != nil {
		t.Fatal(err)
	}
	if reply := receiveMessage(t, codec.writes); reply.ID != 1 {
		t.Fatal("lost correlated response")
	}
	control := Message{Func: "_seagull.control.test", Args: struct{}{}}
	if err := endpoint.send(&control); err != nil {
		t.Fatal(err)
	}
	if reply := receiveMessage(t, codec.writes); reply.Func != control.Func {
		t.Fatal("lost untagged control")
	}
}
