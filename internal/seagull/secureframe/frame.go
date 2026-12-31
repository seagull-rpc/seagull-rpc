// Package secureframe implements the authenticated Seagull v5 envelope.
package secureframe

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/big"
	"sync"

	"golang.org/x/crypto/hkdf"

	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

const (
	Version    = protocol.Version
	headerSize = 10
	// MaxOverhead includes the header, payload length, tag, and maximum random padding.
	MaxOverhead = headerSize + 4 + 16 + 128
)

// Session owns the directional AEADs and sequence numbers of one physical connection.
// Never reuse a root and context pair. A direct path must include a fresh authenticated
// directSessionID in its context.
type Session struct {
	tx, rx                          cipher.AEAD
	sendDirection, receiveDirection byte
	sendSeq, receiveSeq             uint64
	sendMu, receiveMu               sync.Mutex
}

// Derive separates keys by purpose within a Seagull v5 session.
func Derive(root []byte, purpose string) ([]byte, error) {
	if len(root) != 32 || purpose == "" {
		return nil, errors.New("invalid Seagull key or context")
	}
	key := make([]byte, 32)
	_, err := io.ReadFull(hkdf.New(sha256.New, root, nil, []byte("seagull-v5|"+purpose)), key)
	if err != nil {
		clear(key)
		return nil, err
	}
	return key, nil
}

// New selects keys by logical client and server roles regardless of which peer dialed
// QUIC.
func New(root []byte, context string, server bool) (*Session, error) {
	if context == "" {
		return nil, errors.New("missing Seagull context")
	}
	c2s, err := newAEAD(root, context+"|c2s")
	if err != nil {
		return nil, err
	}
	s2c, err := newAEAD(root, context+"|s2c")
	if err != nil {
		return nil, err
	}
	if server {
		return &Session{tx: s2c, rx: c2s, sendDirection: 2, receiveDirection: 1}, nil
	}
	return &Session{tx: c2s, rx: s2c, sendDirection: 1, receiveDirection: 2}, nil
}

func newAEAD(root []byte, purpose string) (cipher.AEAD, error) {
	key, err := Derive(root, purpose)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Seal adds padding after compression and uses a unique nonce derived from the sequence
// number.
func (s *Session) Seal(payload []byte) ([]byte, error) {
	return s.SealParts(nil, payload)
}

// SealParts copies both inputs into a single private frame. The shared bytes
// remain immutable. Only the private copy is sealed in place, with the same
// header, sequence, authentication and random padding as a contiguous payload.
func (s *Session) SealParts(prefix, payload []byte) ([]byte, error) {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if len(prefix) > limits.Compressed-len(payload) {
		return nil, errors.New("Seagull payload exceeds the limit")
	}
	if s.sendSeq == math.MaxUint64 {
		return nil, errors.New("Seagull sequence exhausted")
	}
	pad, err := rand.Int(rand.Reader, big.NewInt(129))
	if err != nil {
		return nil, err
	}
	size := len(prefix) + len(payload)
	length := headerSize + 4 + size + int(pad.Int64())
	frame := make([]byte, length, length+s.tx.Overhead())
	header, body := frame[:headerSize:headerSize], frame[headerSize:]
	binary.BigEndian.PutUint32(body, uint32(size))
	copy(body[4:], prefix)
	copy(body[4+len(prefix):], payload)
	if _, err := rand.Read(body[4+size:]); err != nil {
		return nil, err
	}
	s.sendSeq++
	header[0] = Version
	header[1] = s.sendDirection
	binary.BigEndian.PutUint64(header[2:], s.sendSeq)
	var nonce [12]byte
	binary.BigEndian.PutUint64(nonce[4:], s.sendSeq)
	sealed := s.tx.Seal(body[:0], nonce[:], body, header)
	return frame[:headerSize+len(sealed)], nil
}

// Open updates receive state only after authenticating and validating the envelope.
func (s *Session) Open(frame []byte) ([]byte, error) {
	s.receiveMu.Lock()
	defer s.receiveMu.Unlock()
	if len(frame) < headerSize+4+s.rx.Overhead() || len(frame) > limits.Compressed+MaxOverhead {
		return nil, errors.New("invalid Seagull frame size")
	}
	header := frame[:headerSize]
	if header[0] != Version || header[1] != s.receiveDirection {
		return nil, errors.New("invalid Seagull version or direction")
	}
	seq := binary.BigEndian.Uint64(header[2:])
	if seq == 0 || seq <= s.receiveSeq {
		return nil, errors.New("Seagull replay frame")
	}
	var nonce [12]byte
	binary.BigEndian.PutUint64(nonce[4:], seq)
	body, err := s.rx.Open(nil, nonce[:], frame[headerSize:], header)
	if err != nil {
		return nil, err
	}
	if len(body) < 4 {
		return nil, errors.New("invalid Seagull envelope")
	}
	size := uint64(binary.BigEndian.Uint32(body))
	available := uint64(len(body) - 4)
	if size > available || size > limits.Compressed || available-size > 128 {
		return nil, errors.New("invalid Seagull payload or padding length")
	}
	s.receiveSeq = seq
	return body[4 : 4+int(size)], nil
}
