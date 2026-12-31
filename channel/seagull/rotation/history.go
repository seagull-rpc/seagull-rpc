// Package rotation proves continuity between successive RPC signing keys.
// The application supplies the initial public key. A peer cannot select it.
package rotation

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
)

// A record is version (uint32 big endian), old and new Ed25519 public keys
// and two signatures over the domain-separated first 68 bytes. Fixed widths
// keep the wire representation identical in Go and TypeScript.
const (
	recordBody = 4 + 2*ed25519.PublicKeySize
	// RecordSize is the encoded size of one transition in bytes.
	RecordSize = recordBody + 2*ed25519.SignatureSize
	// MaxRecords limits the number of stored transitions.
	MaxRecords = 4096
	// MaxFileSize is the largest stored identity that [Open] accepts.
	MaxFileSize = ed25519.SeedSize + RecordSize*MaxRecords
	// BatchSize limits the proof bytes carried by one handshake message.
	BatchSize = 32 * RecordSize
	domain    = "seagull-rpc/signing-key-rotation/v1\x00"
)

// ErrInvalid reports malformed or inconsistent rotation data.
var ErrInvalid = errors.New("invalid RPC key rotation proof")

// Signer holds the current private key and an immutable, verified public log.
// A nil History means a single fixed key (e.g. in a test server).
type Signer struct {
	Key     ed25519.PrivateKey
	History *History
}

// History is an immutable chain of verified public key transitions.
// It is safe for concurrent use.
type History struct {
	proof   []byte
	offsets map[string]int
}

func pin(key ed25519.PublicKey) string { return base64.StdEncoding.EncodeToString(key) }

// Suffix returns a copy of the transitions after the known public key.
// It reports false if the history does not contain known.
func (h *History) Suffix(known string) ([]byte, bool) {
	offset, ok := h.offsets[known]
	if !ok {
		return nil, false
	}
	return bytes.Clone(h.proof[offset:]), true
}

// Current reports whether key is the last key in the history.
// A nil history represents an unrotated identity and reports true.
func (h *History) Current(key ed25519.PublicKey) bool {
	if h == nil {
		return true
	}
	off, ok := h.offsets[pin(key)]
	return ok && off == len(h.proof)
}

// Contains reports whether key appears anywhere in the history.
func (h *History) Contains(key ed25519.PublicKey) bool {
	_, ok := h.offsets[pin(key)]
	return ok
}

// Open checks the entire stored chain before making it available to the server.
// The only private material in the file is its first 32 bytes (the current seed).
func Open(data []byte) (Signer, error) {
	if len(data) < ed25519.SeedSize || (len(data)-ed25519.SeedSize)%RecordSize != 0 || len(data) > MaxFileSize {
		return Signer{}, ErrInvalid
	}
	key := ed25519.NewKeyFromSeed(data[:ed25519.SeedSize])
	current := key.Public().(ed25519.PublicKey)
	h := &History{proof: bytes.Clone(data[ed25519.SeedSize:]), offsets: make(map[string]int)}
	first := current
	if len(h.proof) > 0 {
		first = h.proof[4 : 4+ed25519.PublicKeySize]
	}
	head := head{Key: first}
	h.offsets[pin(first)] = 0
	for i := 0; i < len(h.proof); i += RecordSize {
		next, err := head.advance(h.proof[i : i+RecordSize])
		if err != nil || next.Version != uint32(i/RecordSize+1) {
			clear(key)
			return Signer{}, ErrInvalid
		}
		name := pin(next.Key)
		if _, exists := h.offsets[name]; exists {
			clear(key)
			return Signer{}, ErrInvalid
		}
		h.offsets[name] = i + RecordSize
		head = next
	}
	if !head.Key.Equal(current) {
		clear(key)
		return Signer{}, ErrInvalid
	}
	return Signer{Key: key, History: h}, nil
}

// Rotate returns the next seed with the signed public history appended.
// The previous private key is never included.
func (s Signer) Rotate(next ed25519.PrivateKey) ([]byte, error) {
	if len(s.Key) != ed25519.PrivateKeySize || len(next) != ed25519.PrivateKeySize || s.History == nil || !s.History.Current(s.Key.Public().(ed25519.PublicKey)) {
		return nil, ErrInvalid
	}
	pub := next.Public().(ed25519.PublicKey)
	if s.History.Contains(pub) {
		return nil, ErrInvalid
	}
	version := len(s.History.proof)/RecordSize + 1
	if version > MaxRecords {
		return nil, fmt.Errorf("limit of %d rotations reached. Create a new initial key pair", MaxRecords)
	}
	body := binary.BigEndian.AppendUint32(nil, uint32(version))
	body = append(body, s.Key.Public().(ed25519.PublicKey)...)
	body = append(body, pub...)
	payload := append([]byte(domain), body...)
	raw := make([]byte, 0, ed25519.SeedSize+len(s.History.proof)+RecordSize)
	raw = append(raw, next[:ed25519.SeedSize]...)
	raw = append(raw, s.History.proof...)
	raw = append(raw, body...)
	raw = append(raw, ed25519.Sign(s.Key, payload)...)
	raw = append(raw, ed25519.Sign(next, payload)...)
	return raw, nil
}

// head identifies the most recent key verified by a client. A freshly
// embedded pin may be any member of the chain, with no known version yet.
type head struct {
	Key     ed25519.PublicKey
	Version uint32
}

func (h head) advance(record []byte) (head, error) {
	if len(record) != RecordSize || len(h.Key) != ed25519.PublicKeySize {
		return head{}, ErrInvalid
	}
	version := binary.BigEndian.Uint32(record)
	prior := ed25519.PublicKey(record[4 : 4+ed25519.PublicKeySize])
	next := ed25519.PublicKey(record[4+ed25519.PublicKeySize : recordBody])
	if version == 0 || version > MaxRecords || h.Version != 0 && version != h.Version+1 || !h.Key.Equal(prior) || next.Equal(prior) {
		return head{}, ErrInvalid
	}
	payload := append([]byte(domain), record[:recordBody]...)
	if !ed25519.Verify(prior, payload, record[recordBody:recordBody+ed25519.SignatureSize]) ||
		!ed25519.Verify(next, payload, record[recordBody+ed25519.SignatureSize:]) {
		return head{}, ErrInvalid
	}
	return head{Key: next, Version: version}, nil
}
