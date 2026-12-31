package protocol_test

import (
	"bytes"
	"testing"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// Go desktop/CLI clients do not opt in to browser resumption.
// Keep their baseline MessagePack bytes unchanged.
func TestLegacyGoBootstrapEncodingUnchangedByOptionalBrowserFields(t *testing.T) {
	hello := protocol.BootstrapHello{Credentials: []byte("old-go-client"), Profiles: []string{"ws", "quic-ice"}}
	reference := struct {
		Credentials []byte
		Profiles    []string
	}{Credentials: hello.Credentials, Profiles: hello.Profiles}
	got, err := msgpack.Marshal(hello)
	if err != nil {
		t.Fatal(err)
	}
	want, err := msgpack.Marshal(reference)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Go bootstrap changed: got=%x, want=%x", got, want)
	}

	ready := protocol.BootstrapReady{SessionID: "session", ChannelID: "channel"}
	referenceReady := struct {
		SessionID string
		ChannelID string
	}{SessionID: ready.SessionID, ChannelID: ready.ChannelID}
	got, err = msgpack.Marshal(ready)
	if err != nil {
		t.Fatal(err)
	}
	want, err = msgpack.Marshal(referenceReady)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Go ready changed: got=%x, want=%x", got, want)
	}
}
