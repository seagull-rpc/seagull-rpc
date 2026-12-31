package standard

import (
	"crypto/hmac"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"

	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/hkdf"
)

// GenX25519KeyPair generates an X25519 key pair and clamps the private key as specified
// by RFC 7748.
func GenX25519KeyPair() (priv, pub [32]byte, err error) {
	_, err = io.ReadFull(crand.Reader, priv[:])
	if err != nil {
		clear(priv[:])
		return
	}
	// RFC 7748 scalar clamping.
	priv[0] &= 248
	priv[31] &= 127
	priv[31] |= 64
	curve25519.ScalarBaseMult(&pub, &priv)
	return
}

// X25519DH computes the shared secret from the local private key and peer public key.
func X25519DH(priv [32]byte, peerPub [32]byte) ([32]byte, error) {
	defer clear(priv[:])
	shared, err := curve25519.X25519(priv[:], peerPub[:])
	if err != nil {
		return [32]byte{}, err
	}
	defer clear(shared)
	return [32]byte(shared), nil
}

// DeriveSessionKey uses HKDF-SHA256 to derive a 32-byte key from the shared secret,
// nonces, server key ID, and timestamps.
func DeriveSessionKey(dh []byte, clientNonce, serverNonce []byte, serverKeyID string, clientTS, serverTS int64, offeredHash, selectedHash string) ([]byte, error) {
	// Both nonces form the HKDF salt.
	salt := append([]byte{}, clientNonce...)
	salt = append(salt, serverNonce...)
	// The HKDF info binds the key to the server identity and handshake timestamps.
	info := []byte(fmt.Sprintf("seagull-session-v5|%s|%d|%d", serverKeyID, clientTS, serverTS))
	info = appendDictionaryContext(info, offeredHash, selectedHash)
	hk := hkdf.New(sha256.New, dh, salt, info)
	key := make([]byte, 32)
	if _, err := io.ReadFull(hk, key); err != nil {
		clear(key)
		return nil, err
	}
	return key, nil
}

// HandshakeTranscript builds the signed context for Seagull v5.
func HandshakeTranscript(serverPub, clientPub [32]byte, clientNonce, serverNonce []byte, keyID string, clientTS, serverTS int64, offeredHash, selectedHash string) []byte {
	p := append([]byte("seagull-handshake-v5|"), serverPub[:]...)
	p = append(p, clientPub[:]...)
	p = append(p, clientNonce...)
	p = append(p, serverNonce...)
	p = append(p, []byte(keyID)...)
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], uint64(clientTS))
	p = append(p, ts[:]...)
	binary.BigEndian.PutUint64(ts[:], uint64(serverTS))
	p = append(p, ts[:]...)
	return appendDictionaryContext(p, offeredHash, selectedHash)
}

// handshakeResult remains inside standard until the session key is consumed.
type handshakeResult struct {
	Key            []byte
	Dictionary     []byte
	ResumeIdentity string
	ResumeUsed     bool
}

// ResumptionProofMessage binds a single-use ticket to a fresh ephemeral request. Go and
// TypeScript compute HMAC-SHA256 over the message using the ticket secret.
func ResumptionProofMessage(id string, clientPub [32]byte, clientNonce []byte, timestamp int64, offeredHash string) []byte {
	out := append([]byte("seagull-resume-proof-v1|"), id...)
	out = append(out, clientPub[:]...)
	out = append(out, clientNonce...)
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], uint64(timestamp))
	out = append(out, ts[:]...)
	var length [2]byte
	binary.BigEndian.PutUint16(length[:], uint16(len(offeredHash)))
	out = append(out, length[:]...)
	return append(out, offeredHash...)
}

// ResumptionSignatureMessage adds the ticket ID to the Ed25519 transcript only when
// resuming a session.
func ResumptionSignatureMessage(transcript []byte, id string) []byte {
	out := append([]byte{}, transcript...)
	out = append(out, []byte("seagull-resume-sign-v1|")...)
	return append(out, id...)
}

// RotateResumptionKey mixes a secret HMAC that is never transmitted with
// the new ephemeral X25519 root, producing independent directional AES keys.
func RotateResumptionKey(root, mixing []byte) ([]byte, error) {
	hk := hkdf.New(sha256.New, root, mixing, []byte("seagull-resume-rotate-v1"))
	result := make([]byte, 32)
	if _, err := io.ReadFull(hk, result); err != nil {
		clear(result)
		return nil, err
	}
	return result, nil
}

func ResumptionMAC(secret []byte, message []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(message)
	return mac.Sum(nil)
}

func appendDictionaryContext(p []byte, offeredHash, selectedHash string) []byte {
	for _, hash := range []string{offeredHash, selectedHash} {
		var length [2]byte
		binary.BigEndian.PutUint16(length[:], uint16(len(hash)))
		p = append(p, length[:]...)
		p = append(p, hash...)
	}
	return p
}
