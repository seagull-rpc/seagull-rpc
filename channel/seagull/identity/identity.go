// Package identity defines the pinned Seagull v6 server identity.
// The desktop embeds only the public bundle. The ML-DSA seed is independent
// of the Ed25519 key and is expanded only on the server.
package identity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
)

// PrivateSize is the size in bytes of the packed v6 private identity.
const PrivateSize = ed25519.PrivateKeySize + mldsa65.SeedSize

// EncodePublic returns the public bundle in the format accepted by [ParsePublic].
func EncodePublic(ed ed25519.PublicKey, pq []byte) string {
	return "v6:" + base64.StdEncoding.EncodeToString(ed) + ":" + base64.StdEncoding.EncodeToString(pq)
}

// ParsePublic decodes a v6 public bundle. It accepts surrounding whitespace
// and returns independently allocated Ed25519 and ML-DSA public keys.
func ParsePublic(text string) (ed25519.PublicKey, []byte, error) {
	parts := strings.Split(strings.TrimSpace(text), ":")
	if len(parts) == 3 && parts[0] == "v6" {
		ed, e := base64.StdEncoding.Strict().DecodeString(parts[1])
		pq, p := base64.StdEncoding.Strict().DecodeString(parts[2])
		if e == nil && p == nil && len(ed) == ed25519.PublicKeySize && len(pq) == mldsa65.PublicKeySize && EncodePublic(ed, pq) == strings.TrimSpace(text) {
			return ed, pq, nil
		}
	}
	return nil, nil, errors.New("invalid Seagull v6 public key")
}

// Generate creates a new identity. Supply a validated legacy key to retain
// the Ed25519 identity during the one-time v5 to v6 upgrade.
func Generate(legacy ed25519.PrivateKey) ([]byte, string, error) {
	if legacy == nil {
		_, sk, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, "", err
		}
		defer clear(sk)
		legacy = sk
	}
	if !validEd(legacy) {
		return nil, "", errors.New("invalid Ed25519 key")
	}
	raw := make([]byte, PrivateSize)
	copy(raw, legacy)
	seed := (*[mldsa65.SeedSize]byte)(raw[ed25519.PrivateKeySize:])
	if _, err := rand.Read(seed[:]); err != nil {
		clear(raw)
		return nil, "", err
	}
	pub, _ := mldsa65.NewKeyFromSeed(seed)
	return raw, EncodePublic(legacy.Public().(ed25519.PublicKey), pub.Bytes()), nil
}

func validEd(key ed25519.PrivateKey) bool {
	if len(key) != ed25519.PrivateKeySize {
		return false
	}
	derived := ed25519.NewKeyFromSeed(key[:ed25519.SeedSize])
	defer clear(derived)
	return bytes.Equal(key, derived)
}

// Open verifies both public pins before returning the packed signing keys.
func Open(raw []byte, public string) (ed25519.PrivateKey, []byte, error) {
	if len(raw) != PrivateSize {
		return nil, nil, errors.New("Seagull v6 private.key requires a matching hybrid key pair")
	}
	ed := ed25519.PrivateKey(raw[:ed25519.PrivateKeySize])
	pub, priv := mldsa65.NewKeyFromSeed((*[mldsa65.SeedSize]byte)(raw[ed25519.PrivateKeySize:]))
	if !validEd(ed) || EncodePublic(ed.Public().(ed25519.PublicKey), pub.Bytes()) != strings.TrimSpace(public) {
		return nil, nil, errors.New("Seagull v6 private.key and pub.key do not match")
	}
	return bytes.Clone(ed), priv.Bytes(), nil
}
