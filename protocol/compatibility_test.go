package protocol_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/vmihailenco/msgpack/v5"

	messagepack "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// The v5 handshake vectors use a fixed digest as input. The separately
// published compression fixture is trained only on synthetic chat events.
func TestV5FixtureChecksums(t *testing.T) {
	manifest, err := os.ReadFile("testdata/v5/SHA256SUMS")
	if err != nil {
		t.Fatal(err)
	}
	var expected strings.Builder
	for _, name := range []string{"baseline.json", "resumption.json", "seagull.dict"} {
		data, err := os.ReadFile("testdata/v5/" + name)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		expected.WriteString(hex.EncodeToString(sum[:]) + "  " + name + "\n")
	}
	if string(manifest) != expected.String() {
		t.Fatal("v5 test fixtures differ from the manifest")
	}
}

func TestV5BaselineCompatibility(t *testing.T) {
	data, err := os.ReadFile("testdata/v5/baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors map[string]string
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	values := map[string]any{
		"hello": protocol.BootstrapHello{Credentials: []byte("fixture-token"), Profiles: []string{"ws"}}, "ready": protocol.BootstrapReady{SessionID: "session", ChannelID: "channel"},
		"begin":  protocol.UploadBeginRequest{ID: "transfer", Meta: protocol.UploadMeta{Hash: "1f8ac10f23c5b5bc1167bda84b833e5c057a77d2", Size: 6, SHA256: bytes.Repeat([]byte{5}, 32)}, ChannelID: "channel"},
		"resume": protocol.UploadResumeRequest{ID: "transfer", ChannelID: "channel", ResumeID: "resume", Generation: 9007199254740993},
		"chunk":  protocol.UploadChunk{ID: "transfer", Generation: 1, Offset: 3, Data: []byte{0, 128, 255}}, "finish": protocol.UploadRequest{ID: "transfer", Generation: 1}, "stream": protocol.UploadStreamHeader{ID: "transfer", Generation: 1, StreamID: "stream"},
	}
	for _, kind := range []string{"prepare", "commit", "active", "drained"} {
		values[kind] = protocol.Control{Kind: kind, ChannelID: "channel", Profile: "ws", Epoch: 9007199254740993}
	}
	for name, value := range values {
		t.Run(name, func(t *testing.T) {
			expected, err := hex.DecodeString(vectors["dto_"+name])
			if err != nil {
				t.Fatal(err)
			}
			actual, err := msgpack.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			var a, b any
			if err := msgpack.Unmarshal(expected, &a); err != nil {
				t.Fatal(err)
			}
			if err := msgpack.Unmarshal(actual, &b); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("wire DTO changed: expected=%#v actual=%#v", a, b)
			}
		})
	}
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	for _, name := range []string{"c2s", "s2c"} {
		t.Run(name, func(t *testing.T) {
			receiver, err := secureframe.New(key, "seagull-channel", name == "c2s")
			if err != nil {
				t.Fatal(err)
			}
			frame, err := hex.DecodeString(vectors[name])
			if err != nil {
				t.Fatal(err)
			}
			plain, err := receiver.Open(frame)
			if err != nil {
				t.Fatal(err)
			}
			expected, _ := hex.DecodeString(vectors[name+"_plain"])
			if !bytes.Equal(plain, expected) {
				t.Fatal("baseline encrypted payload changed")
			}
			var envelope rpc.Message
			if err := messagepack.Unmarshal(plain, &envelope); err != nil {
				t.Fatal(err)
			}
			if envelope.ID != 9007199254740993 || envelope.Func != "fixture" || envelope.Error != nil || envelope.Result != nil {
				t.Fatalf("RPC envelope changed: %#v", envelope)
			}
			var chunk protocol.UploadChunk
			if err := messagepack.UnmarshalArgs(&envelope, &chunk); err != nil {
				t.Fatal(err)
			}
			if chunk.ID != "" || chunk.Generation != 0 || chunk.Offset != 0 || !bytes.Equal(chunk.Data, []byte{0, 128, 255}) {
				t.Fatalf("binary RPC arguments changed: %#v", chunk)
			}
			if _, err := receiver.Open(frame); err == nil {
				t.Fatal("accepted replay")
			}
		})
	}
	t.Run("rpc_error", func(t *testing.T) {
		payload, err := hex.DecodeString(vectors["rpc_error"])
		if err != nil {
			t.Fatal(err)
		}
		var envelope rpc.Message
		if err := messagepack.Unmarshal(payload, &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.ID != 1 || envelope.Func != "" || envelope.Error == nil || envelope.Error.Code != 0 || envelope.Error.Msg != "fixture" || envelope.Args != nil || envelope.Result != nil {
			t.Fatalf("RPC error envelope changed: %#v", envelope)
		}
	})
}
