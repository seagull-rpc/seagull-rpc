package rotation

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestPublicKeysUsesVerifiedHistory(t *testing.T) {
	keys, _, signer := chain(t, 3)
	got, err := signer.History.PublicKeys(pub(keys[3]))
	if err != nil || len(got) != len(keys) {
		t.Fatalf("keys=%v err=%v", got, err)
	}
	for i, k := range keys {
		sum := sha256.Sum256(pub(k))
		if got[i].Generation != uint32(i) || got[i].Fingerprint != hex.EncodeToString(sum[:]) {
			t.Fatalf("generation %d: %+v", i, got[i])
		}
	}
	got[0].Fingerprint = "changed"
	again, err := signer.History.PublicKeys(pub(keys[3]))
	if err != nil || again[0].Fingerprint == "changed" {
		t.Fatalf("mutable result: %v %v", again, err)
	}
	if _, err = signer.History.PublicKeys(pub(keys[0])); err == nil {
		t.Fatal("accepted non-current key")
	}
	var empty *History
	single, err := empty.PublicKeys(pub(keys[0]))
	if err != nil || len(single) != 1 || single[0].Generation != 0 {
		t.Fatalf("single: %v %v", single, err)
	}
	if _, err = empty.PublicKeys(nil); err == nil {
		t.Fatal("accepted malformed key")
	}
	if _, err = (&History{}).PublicKeys(pub(keys[0])); err == nil {
		t.Fatal("accepted unverified history")
	}
}
