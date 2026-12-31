package standard

import (
	"crypto/ed25519"
	"crypto/mlkem"
	crand "crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"

	link "github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

var ErrServerKey = link.ErrServerKey

// performClientHandshake creates an ephemeral key pair and nonce, verifies the server
// signature, key ID, and timestamp, and derives the session key.
func performClientHandshake(conn transport.FrameConn, trust *rotation.Trust, expectedServerKeyID string, pqPin, dictionary []byte, resume *ResumeTicket) (*handshakeResult, error) {
	candidate, err := trust.Begin()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrServerKey, err)
	}
	clientEphPriv, clientEphPub, err := GenX25519KeyPair()
	if err != nil {
		return nil, fmt.Errorf("gen client eph: %w", err)
	}
	defer clear(clientEphPriv[:])
	clientNonce := make([]byte, 12)
	if _, err := crand.Read(clientNonce); err != nil {
		return nil, fmt.Errorf("gen client nonce: %w", err)
	}
	clientTS := time.Now().Unix()

	offeredHash := compress.DictionaryHash(dictionary)
	req := protocol.HandshakeRequest{
		TrustedKey:                candidate.Known(),
		CompressionDictionaryHash: offeredHash,
		Version:                   secureframe.Version,
		Type:                      "handshake_request",
		ClientEphemeralPub:        base64.StdEncoding.EncodeToString(clientEphPub[:]),
		ClientNonce:               base64.StdEncoding.EncodeToString(clientNonce),
		Timestamp:                 clientTS,
	}
	var kem *mlkem.DecapsulationKey768
	var kemPub []byte
	if pqPin != nil {
		kem, err = mlkem.GenerateKey768()
		if err != nil {
			return nil, err
		}
		kemPub = kem.EncapsulationKey().Bytes()
		req.Version = protocol.HybridVersion
		req.MLKEMPublicKey = base64.StdEncoding.EncodeToString(kemPub)
	}
	if resume != nil {
		req.ResumptionID = resume.ID
		message := ResumptionProofMessage(resume.ID, clientEphPub, clientNonce, clientTS, offeredHash)
		if kem != nil {
			message = HybridProof(kemPub, message)
		}
		proof := ResumptionMAC(resume.Secret[:], message)
		req.ResumptionProof = base64.StdEncoding.EncodeToString(proof)
		clear(proof)
	}
	reqB, _ := json.Marshal(req)
	conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
	if err := conn.WriteMessage(transport.TextMessage, reqB); err != nil {
		return nil, fmt.Errorf("write handshake req: %w", err)
	}

	conn.SetReadLimit(limits.Handshake)
	conn.SetReadDeadline(time.Now().Add(8 * time.Second))
	var resp protocol.HandshakeResponse
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			return nil, fmt.Errorf("read handshake resp: %w", err)
		}
		if mt != transport.TextMessage {
			return nil, errors.New("expected text handshake response")
		}
		resp = protocol.HandshakeResponse{}
		if err := json.Unmarshal(data, &resp); err != nil {
			return nil, fmt.Errorf("unmarshal handshake resp: %w", err)
		}
		if resp.Type == "unknown_server_key" {
			return nil, ErrServerKey
		}
		if resp.Type != "key_rotation" {
			break
		}
		if resp.Version != req.Version || len(resp.KeyProof) != rotation.BatchSize || candidate.Extend(resp.KeyProof) != nil {
			return nil, ErrServerKey
		}
	}
	if resp.KeyProof != nil {
		if err := candidate.Extend(resp.KeyProof); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrServerKey, err)
		}
	}

	if resp.Version != req.Version || (kem == nil && (resp.MLKEMCiphertext != "" || resp.MLDSASignature != "")) {
		return nil, errors.New("unsupported Seagull handshake version")
	}
	if err := compress.ValidateDictionaryHash(resp.CompressionDictionaryHash); err != nil {
		return nil, err
	}
	if resp.CompressionDictionaryHash != "" && resp.CompressionDictionaryHash != offeredHash {
		return nil, errors.New("server confirmed a compression dictionary that was not offered")
	}
	if resp.Type != "handshake_response" {
		return nil, fmt.Errorf("unexpected handshake type: %s", resp.Type)
	}
	if len(resp.ServerKeyID) == 0 || len(resp.ServerKeyID) > 128 {
		return nil, errors.New("server_key_id must contain 1 to 128 bytes")
	}
	if expectedServerKeyID != "" && resp.ServerKeyID != expectedServerKeyID {
		return nil, fmt.Errorf("%w (server_key_id: got %q, want %q)", ErrServerKey, resp.ServerKeyID, expectedServerKeyID)
	}
	// Allow up to 30 seconds of clock skew in the response timestamp.
	if resp.Timestamp == 0 {
		return nil, errors.New("handshake response missing timestamp")
	}
	respTime := time.Unix(resp.Timestamp, 0)
	if d := time.Since(respTime); d < -30*time.Second || d > 30*time.Second {
		return nil, fmt.Errorf("handshake response timestamp out of range: %v", d)
	}

	serverEphPubB, err := base64.StdEncoding.DecodeString(resp.ServerEphemeralPub)
	if err != nil || len(serverEphPubB) != 32 {
		return nil, errors.New("invalid server_ephemeral_pub")
	}
	var serverEphPub [32]byte
	copy(serverEphPub[:], serverEphPubB)

	serverNonce, err := base64.StdEncoding.DecodeString(resp.ServerNonce)
	if err != nil || len(serverNonce) != 12 {
		return nil, errors.New("server_nonce must contain exactly 12 bytes")
	}

	if resp.ResumptionAccepted != (resume != nil) {
		return nil, errors.New("resumption mode does not match the handshake request")
	}
	// Verify the signature over both ephemeral keys, both nonces, KeyID, and the
	// timestamps.
	sigB, err := base64.StdEncoding.DecodeString(resp.Signature)
	if err != nil {
		return nil, errors.New("invalid signature encoding")
	}
	signPayload := HandshakeTranscript(serverEphPub, clientEphPub, clientNonce, serverNonce, resp.ServerKeyID, clientTS, resp.Timestamp, offeredHash, resp.CompressionDictionaryHash)

	if resume != nil {
		signPayload = ResumptionSignatureMessage(signPayload, resume.ID)
	}
	var ciphertext []byte
	if kem != nil {
		ciphertext, err = DecodeHybridField(resp.MLKEMCiphertext, mlkem.CiphertextSize768)
		if err != nil {
			return nil, err
		}
		signPayload = HybridTranscript(kemPub, ciphertext, signPayload)
	}
	if !ed25519.Verify(candidate.Public(), signPayload, sigB) {
		return nil, fmt.Errorf("%w (signature)", ErrServerKey)
	}

	if kem != nil {
		var pub mldsa65.PublicKey
		sig, e := DecodeHybridField(resp.MLDSASignature, mldsa65.SignatureSize)
		if e != nil || pub.UnmarshalBinary(pqPin) != nil || !mldsa65.Verify(&pub, signPayload, nil, sig) {
			return nil, fmt.Errorf("%w (ML-DSA-65)", ErrServerKey)
		}
	}
	dh, err := X25519DH(clientEphPriv, serverEphPub)
	defer clear(dh[:])
	if err != nil {
		return nil, fmt.Errorf("compute dh: %w", err)
	}

	// Derive the session key from the shared secret and authenticated handshake
	// context.
	var sessionKey []byte
	if kem != nil {
		kemSecret, e := kem.Decapsulate(ciphertext)
		if e != nil {
			return nil, e
		}
		defer clear(kemSecret)
		sessionKey, err = HybridRoot(kemSecret, dh[:], signPayload)
	} else {
		sessionKey, err = DeriveSessionKey(dh[:], clientNonce, serverNonce, resp.ServerKeyID, clientTS, resp.Timestamp, offeredHash, resp.CompressionDictionaryHash)
	}
	if err != nil {
		return nil, fmt.Errorf("derive session key: %w", err)
	}

	if resume != nil {
		mixing := ResumptionMAC(resume.Secret[:], append([]byte("seagull-resume-key-v1|"), signPayload...))
		rotated, err := RotateResumptionKey(sessionKey, mixing)
		clear(sessionKey)
		clear(mixing)
		if err != nil {
			return nil, err
		}
		sessionKey = rotated
	}
	if err := candidate.Commit(); err != nil {
		clear(sessionKey)
		return nil, fmt.Errorf("%w: %w", ErrServerKey, err)
	}
	var selected []byte
	if resp.CompressionDictionaryHash != "" {
		selected = dictionary
	}
	return &handshakeResult{Key: sessionKey, Dictionary: selected, ResumeUsed: resume != nil}, nil
}
