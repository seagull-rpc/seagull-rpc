package standard

import (
	"bytes"
	"crypto/ed25519"
	"crypto/mlkem"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
)

func TestHandshakeBaselineVectors(t *testing.T) {
	data, err := os.ReadFile("../../../protocol/testdata/v5/baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors map[string]string
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	var cp, sp, priv [32]byte
	c, _ := hex.DecodeString(vectors["client_pub"])
	s, _ := hex.DecodeString(vectors["server_pub"])
	copy(cp[:], c)
	copy(sp[:], s)
	copy(priv[:], bytes.Repeat([]byte{1}, 32))
	priv[0] &= 248
	priv[31] &= 127
	priv[31] |= 64

	dh, err := X25519DH(priv, sp)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ suffix, offered, selected string }{
		{"", "", ""},
		{"_dictionary", vectors["dictionary_sha256"], vectors["dictionary_sha256"]},
		{"_declined", vectors["dictionary_sha256"], ""},
	} {
		t.Run("decision"+tc.suffix, func(t *testing.T) {
			transcript := HandshakeTranscript(sp, cp, bytes.Repeat([]byte{3}, 12), bytes.Repeat([]byte{4}, 12), "fixture", 1700000000, 1700000001, tc.offered, tc.selected)
			if hex.EncodeToString(transcript) != vectors["transcript"+tc.suffix] {
				t.Fatal("signature transcript changed")
			}
			seed := make([]byte, 32)
			for i := range seed {
				seed[i] = byte(i)
			}
			signature := ed25519.Sign(ed25519.NewKeyFromSeed(seed), transcript)
			if hex.EncodeToString(signature) != vectors["signature"+tc.suffix] {
				t.Fatal("signature changed")
			}
			root, err := DeriveSessionKey(dh[:], bytes.Repeat([]byte{3}, 12), bytes.Repeat([]byte{4}, 12), "fixture", 1700000000, 1700000001, tc.offered, tc.selected)
			if err != nil {
				t.Fatal(err)
			}
			if hex.EncodeToString(root) != vectors["root"+tc.suffix] {
				t.Fatal("handshake KDF changed")
			}
		})
	}
}

func TestResumptionConformanceVectors(t *testing.T) {
	data, err := os.ReadFile("../../../protocol/testdata/v5/resumption.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		TicketID            string `json:"ticket_id"`
		Secret              string `json:"secret"`
		ClientPub           string `json:"client_pub"`
		ClientNonce         string `json:"client_nonce"`
		ClientTimestamp     int64  `json:"client_timestamp"`
		OfferedHash         string `json:"offered_hash"`
		OrdinaryTranscript  string `json:"ordinary_transcript"`
		OrdinaryRoot        string `json:"ordinary_root"`
		ProofMessage        string `json:"proof_message"`
		Proof               string `json:"proof"`
		SignatureTranscript string `json:"signature_transcript"`
		Mixing              string `json:"mixing"`
		RotatedRoot         string `json:"rotated_root"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	decode := func(raw string) []byte {
		t.Helper()
		b, err := hex.DecodeString(raw)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var pub [32]byte
	copy(pub[:], decode(v.ClientPub))
	proofMessage := ResumptionProofMessage(v.TicketID, pub, decode(v.ClientNonce), v.ClientTimestamp, v.OfferedHash)
	if hex.EncodeToString(proofMessage) != v.ProofMessage {
		t.Fatal("resumption proof message differs from the RFC vector")
	}
	if hex.EncodeToString(ResumptionMAC(decode(v.Secret), proofMessage)) != v.Proof {
		t.Fatal("HMAC proof differs from the RFC vector")
	}
	signed := ResumptionSignatureMessage(decode(v.OrdinaryTranscript), v.TicketID)
	if hex.EncodeToString(signed) != v.SignatureTranscript {
		t.Fatal("signed resumption transcript differs from the RFC vector")
	}
	mixing := ResumptionMAC(decode(v.Secret), append([]byte("seagull-resume-key-v1|"), signed...))
	if hex.EncodeToString(mixing) != v.Mixing {
		t.Fatal("resumption mixing differs from the RFC vector")
	}
	rotated, err := RotateResumptionKey(decode(v.OrdinaryRoot), mixing)
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(rotated) != v.RotatedRoot {
		t.Fatal("resumed root differs from the RFC vector")
	}
}

// The frozen v6 fixture extends the canonical dictionaryless v5 transcript.
func TestHybridBaseline(t *testing.T) {
	load := func(version string) map[string][]byte {
		raw, err := os.ReadFile("../../../protocol/testdata/" + version + "/baseline.json")
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]string
		if err = json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		out := map[string][]byte{}
		for k, v := range fields {
			out[k], err = hex.DecodeString(v)
			if err != nil {
				t.Fatal(k, err)
			}
		}
		return out
	}
	old, v := load("v5"), load("v6")
	key, err := mlkem.NewDecapsulationKey768(v["seed"])
	if err != nil || !bytes.Equal(key.EncapsulationKey().Bytes(), v["kem"]) {
		t.Fatal("KEM key", err)
	}
	secret, err := key.Decapsulate(v["ciphertext"])
	if err != nil {
		t.Fatal(err)
	}
	signed := HybridTranscript(v["kem"], v["ciphertext"], old["transcript"])
	sum := sha256.Sum256(signed)
	var pub mldsa65.PublicKey
	if !bytes.Equal(sum[:], v["digest"]) || !ed25519.Verify(v["ed"], signed, v["edSig"]) || pub.UnmarshalBinary(v["dsa"]) != nil || !mldsa65.Verify(&pub, signed, nil, v["dsaSig"]) {
		t.Fatal("hybrid signatures")
	}
	dh, err := X25519DH([32]byte(bytes.Repeat([]byte{1}, 32)), [32]byte(old["server_pub"]))
	if err != nil {
		t.Fatal(err)
	}
	root, err := HybridRoot(secret, dh[:], signed)
	if err != nil || !bytes.Equal(root, v["root"]) {
		t.Fatal("hybrid root", err)
	}
}
