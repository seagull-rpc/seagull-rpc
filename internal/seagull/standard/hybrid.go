package standard

import (
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"errors"
)

// HybridTranscript prefixes fixed-width ML-KEM-768 fields to the entire
// authenticated v5 context (including the optional resumption suffix).
func HybridTranscript(pub, ciphertext, context []byte) []byte {
	b := append([]byte("seagull-hybrid-v6|"), pub...)
	b = append(b, ciphertext...)
	return append(b, context...)
}

func HybridProof(pub, proof []byte) []byte {
	return append(append([]byte("seagull-resume-proof-v6|"), pub...), proof...)
}

func HybridRoot(kem, dh, transcript []byte) ([]byte, error) {
	salt := sha256.Sum256(transcript)
	var input [64]byte
	defer clear(input[:])
	copy(input[:32], kem)
	copy(input[32:], dh)
	return hkdf.Key(sha256.New, input[:], salt[:], "seagull-session-v6|", 32)
}

func DecodeHybridField(s string, size int) ([]byte, error) {
	if len(s) == base64.StdEncoding.EncodedLen(size) {
		data, err := base64.StdEncoding.Strict().DecodeString(s)
		if err == nil && len(data) == size {
			return data, nil
		}
	}
	return nil, errors.New("invalid hybrid handshake field")
}
