package rotation

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
)

// PublicKey is one verified generation of a signing identity. Fingerprint is
// the lowercase hexadecimal SHA-256 of its Ed25519 public key.
type PublicKey struct {
	Generation  uint32
	Fingerprint string
}

// PublicKeys returns the verified public history in generation order. The
// supplied current key must be the head of the history. A nil history denotes
// a single public key, at generation zero. No private key is accepted.
func (h *History) PublicKeys(current ed25519.PublicKey) ([]PublicKey, error) {
	if len(current) != ed25519.PublicKeySize {
		return nil, ErrInvalid
	}
	if h == nil {
		return []PublicKey{publicKey(0, current)}, nil
	}
	if len(h.proof)%RecordSize != 0 || !h.Current(current) {
		return nil, ErrInvalid
	}
	if len(h.proof) == 0 {
		return []PublicKey{publicKey(0, current)}, nil
	}
	keys := make([]PublicKey, 0, 1+len(h.proof)/RecordSize)
	keys = append(keys, publicKey(0, h.proof[4:4+ed25519.PublicKeySize]))
	for offset := 0; offset < len(h.proof); offset += RecordSize {
		generation := uint32(offset/RecordSize + 1)
		next := h.proof[offset+4+ed25519.PublicKeySize : offset+recordBody]
		keys = append(keys, publicKey(generation, next))
	}
	return keys, nil
}
func publicKey(generation uint32, key []byte) PublicKey {
	digest := sha256.Sum256(key)
	return PublicKey{Generation: generation, Fingerprint: hex.EncodeToString(digest[:])}
}
