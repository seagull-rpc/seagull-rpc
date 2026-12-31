package dial

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestRotationProofIsNotCommittedBeforeHandshakeAuthentication(t *testing.T) {
	key := func(i int) ed25519.PrivateKey {
		s := sha256.Sum256([]byte(fmt.Sprintf("handshake rotation %d", i)))
		return ed25519.NewKeyFromSeed(s[:])
	}
	initial := key(0)
	signer, err := rotation.Open(initial.Seed())
	if err != nil {
		t.Fatal(err)
	}
	var raw []byte
	for i := 1; i <= 33; i++ {
		raw, err = signer.Rotate(key(i))
		if err != nil {
			t.Fatal(err)
		}
		signer, err = rotation.Open(raw)
		if err != nil {
			t.Fatal(err)
		}
	}
	proof := raw[ed25519.SeedSize:]
	first, _ := json.Marshal(protocol.HandshakeResponse{Version: secureframe.Version, Type: "key_rotation", KeyProof: proof[:rotation.BatchSize]})
	resp := protocol.HandshakeResponse{Version: secureframe.Version, Type: "handshake_response", KeyProof: proof[rotation.BatchSize:], ServerKeyID: "test", Timestamp: time.Now().Unix(), ServerNonce: base64.StdEncoding.EncodeToString(make([]byte, 12)), ServerEphemeralPub: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32)), Signature: base64.StdEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))}
	last, _ := json.Marshal(resp)
	conn := &rotationFrames{frames: [][]byte{first, last}}
	store := rotation.FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
	initialPub := initial.Public().(ed25519.PublicKey)
	_, err = (&standard.Client{Trust: rotation.NewTrust(initialPub, store)}).Handshake(context.Background(), conn)
	if err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("expected signature rejection, got %v", err)
	}
	candidate, err := rotation.NewTrust(initialPub, store).Begin()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(candidate.Public(), initialPub) {
		t.Fatal("unauthenticated rotation persisted")
	}
}

type rotationFrames struct{ frames [][]byte }

func (f *rotationFrames) ReadMessage() (int, []byte, error) {
	if len(f.frames) == 0 {
		return 0, nil, fmt.Errorf("unexpected read")
	}
	b := f.frames[0]
	f.frames = f.frames[1:]
	return websocket.TextMessage, b, nil
}
func (*rotationFrames) WriteMessage(int, []byte) error   { return nil }
func (*rotationFrames) SetReadLimit(int64)               {}
func (*rotationFrames) SetReadDeadline(time.Time) error  { return nil }
func (*rotationFrames) SetWriteDeadline(time.Time) error { return nil }
func (*rotationFrames) Close() error                     { return nil }
