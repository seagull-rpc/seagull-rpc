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

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// performServerHandshake validates the client request, signs the response with the
// server's ephemeral public key and nonce in the payload, and derives the session key.
func performServerHandshake(conn transport.FrameConn, cfg *Server) (*handshakeResult, error) {
	if cfg == nil || cfg.SignPriv == nil || len(cfg.SignPriv) == 0 || cfg.KeyID == "" {
		return nil, errors.New("server config incomplete: SignPriv and KeyID required")
	}
	// Limit KeyID to 128 bytes before allocating the signature payload.
	if len(cfg.KeyID) > 128 {
		return nil, fmt.Errorf("server KeyID too long: %d bytes", len(cfg.KeyID))
	}

	// Bound the wait for an incomplete handshake.
	conn.SetReadLimit(limits.Handshake)
	conn.SetReadDeadline(time.Now().Add(8 * time.Second))
	mt, data, err := conn.ReadMessage()
	if err != nil {
		return nil, fmt.Errorf("read handshake req: %w", err)
	}
	if mt != transport.TextMessage {
		return nil, errors.New("expected text message for handshake")
	}
	var req protocol.HandshakeRequest
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, fmt.Errorf("unmarshal handshake req: %w", err)
	}

	version := secureframe.Version
	if cfg.MLDSAPrivateKey != nil {
		version = protocol.HybridVersion
	}
	if req.Version != version || (version == secureframe.Version && req.MLKEMPublicKey != "") {
		return nil, errors.New("unsupported Seagull handshake version")
	}
	if err := compress.ValidateDictionaryHash(req.CompressionDictionaryHash); err != nil {
		return nil, err
	}
	var dictionary []byte
	selectedHash := ""
	if cfg.Dictionary != nil && req.CompressionDictionaryHash == cfg.DictionaryHash {
		dictionary = cfg.Dictionary
	}
	if len(dictionary) != 0 {
		selectedHash = req.CompressionDictionaryHash
	}
	if req.Type != "handshake_request" {
		return nil, fmt.Errorf("unexpected handshake type: %s", req.Type)
	}
	// Allow up to 30 seconds of clock skew in the request timestamp.
	if req.Timestamp == 0 {
		return nil, errors.New("handshake request missing timestamp")
	}
	reqTime := time.Unix(req.Timestamp, 0)
	if d := time.Since(reqTime); d < -30*time.Second || d > 30*time.Second {
		return nil, fmt.Errorf("handshake request timestamp out of range: %v", d)
	}

	clientEphPubB, err := base64.StdEncoding.DecodeString(req.ClientEphemeralPub)
	if err != nil || len(clientEphPubB) != 32 {
		return nil, errors.New("invalid client_ephemeral_pub")
	}
	var clientEphPub [32]byte
	copy(clientEphPub[:], clientEphPubB)

	var kem *mlkem.EncapsulationKey768
	var kemPub []byte
	if version == protocol.HybridVersion {
		kemPub, err = DecodeHybridField(req.MLKEMPublicKey, mlkem.EncapsulationKeySize768)
		if err != nil {
			return nil, err
		}
		kem, err = mlkem.NewEncapsulationKey768(kemPub)
		if err != nil {
			return nil, err
		}
	}
	// A reset discards all prior pins. Reject unknown or missing pins before
	// consuming a resume ticket, opening a session or asking for credentials.
	var proof []byte
	if cfg.KeyHistory != nil {
		var ok bool
		proof, ok = cfg.KeyHistory.Suffix(req.TrustedKey)
		if !ok {
			conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
			_ = conn.WriteMessage(transport.TextMessage, []byte(`{"type":"unknown_server_key"}`))
			return nil, errors.New("client has an unknown server key")
		}
	}
	var resuming ResumeTicket
	resumeUsed := req.ResumptionID != "" || req.ResumptionProof != ""
	if resumeUsed {
		if cfg.Consume == nil || req.ResumptionID == "" || req.ResumptionProof == "" {
			return nil, errors.New("resumption not available")
		}
		proof, err := base64.StdEncoding.DecodeString(req.ResumptionProof)
		if err != nil || len(proof) != 32 {
			return nil, errors.New("invalid resumption proof format")
		}
		// Nonce and timestamp are validated before consuming the one-use ticket.
		// The ticket is used only to bind cryptographic continuity; bootstrap
		// credentials and authorization are still mandatory.
	}

	clientNonce, err := base64.StdEncoding.DecodeString(req.ClientNonce)
	if err != nil {
		return nil, errors.New("invalid client_nonce")
	}
	if len(clientNonce) != 12 {
		return nil, errors.New("client_nonce must contain exactly 12 bytes")
	}

	if resumeUsed {
		proof, _ := base64.StdEncoding.DecodeString(req.ResumptionProof)
		message := ResumptionProofMessage(req.ResumptionID, clientEphPub, clientNonce, req.Timestamp, req.CompressionDictionaryHash)
		if kem != nil {
			message = HybridProof(kemPub, message)
		}
		resuming, err = cfg.Consume(req.ResumptionID, proof, message)
		clear(proof)
		if err != nil {
			return nil, err
		}
		defer clear(resuming.Secret[:])
	}

	serverEphPriv, serverEphPub, err := GenX25519KeyPair()
	if err != nil {
		return nil, fmt.Errorf("generate server ephermal: %w", err)
	}
	defer clear(serverEphPriv[:])
	serverNonce := make([]byte, 12)
	if _, err := crand.Read(serverNonce); err != nil {
		return nil, fmt.Errorf("generate server nonce: %w", err)
	}
	serverTS := time.Now().Unix()

	dh, err := X25519DH(serverEphPriv, clientEphPub)
	defer clear(dh[:])
	if err != nil {
		return nil, fmt.Errorf("compute dh: %w", err)
	}

	// The signature covers both ephemeral keys, both nonces, KeyID, and the timestamps.
	signPayload := HandshakeTranscript(serverEphPub, clientEphPub, clientNonce, serverNonce, cfg.KeyID, req.Timestamp, serverTS, req.CompressionDictionaryHash, selectedHash)

	if resumeUsed {
		signPayload = ResumptionSignatureMessage(signPayload, req.ResumptionID)
	}
	var kemSecret, ciphertext, pqSignature []byte
	if kem != nil {
		kemSecret, ciphertext = kem.Encapsulate()
		defer clear(kemSecret)
		signPayload = HybridTranscript(kemPub, ciphertext, signPayload)
		var signer mldsa65.PrivateKey
		if err := signer.UnmarshalBinary(cfg.MLDSAPrivateKey); err != nil {
			return nil, err
		}
		pqSignature = make([]byte, mldsa65.SignatureSize)
		if err := mldsa65.SignTo(&signer, signPayload, nil, true, pqSignature); err != nil {
			return nil, err
		}
	}
	signature := ed25519.Sign(cfg.SignPriv, signPayload)

	resp := protocol.HandshakeResponse{
		ResumptionAccepted:        resumeUsed,
		CompressionDictionaryHash: selectedHash,
		Version:                   version,
		MLKEMCiphertext:           base64.StdEncoding.EncodeToString(ciphertext),
		MLDSASignature:            base64.StdEncoding.EncodeToString(pqSignature),
		Type:                      "handshake_response",
		ServerEphemeralPub:        base64.StdEncoding.EncodeToString(serverEphPub[:]),
		ServerNonce:               base64.StdEncoding.EncodeToString(serverNonce),
		ServerKeyID:               cfg.KeyID,
		Signature:                 base64.StdEncoding.EncodeToString(signature),
		Timestamp:                 serverTS,
	}
	// Most handshakes have no proof. Long offline intervals use additional
	// frames under the same deadline, without increasing the frame limit.
	conn.SetWriteDeadline(time.Now().Add(8 * time.Second))
	for len(proof) > rotation.BatchSize {
		part := protocol.HandshakeResponse{Version: version, Type: "key_rotation", KeyProof: proof[:rotation.BatchSize]}
		if err := writeHandshakeResponse(conn, part); err != nil {
			return nil, err
		}
		proof = proof[rotation.BatchSize:]
	}
	resp.KeyProof = proof
	if err := writeHandshakeResponse(conn, resp); err != nil {
		return nil, err
	}

	// Derive the session key from the shared secret, nonces, KeyID, and timestamps.
	var sessionKey []byte
	if kem != nil {

		sessionKey, err = HybridRoot(kemSecret, dh[:], signPayload)
	} else {
		sessionKey, err = DeriveSessionKey(dh[:], clientNonce, serverNonce, cfg.KeyID, req.Timestamp, serverTS, req.CompressionDictionaryHash, selectedHash)
	}
	if err != nil {
		return nil, fmt.Errorf("derive session key: %w", err)
	}

	if resumeUsed {
		mixing := ResumptionMAC(resuming.Secret[:], append([]byte("seagull-resume-key-v1|"), signPayload...))
		rotated, err := RotateResumptionKey(sessionKey, mixing)
		clear(sessionKey)
		clear(mixing)
		if err != nil {
			return nil, err
		}
		sessionKey = rotated
	}
	return &handshakeResult{Key: sessionKey, Dictionary: dictionary,
		ResumeUsed: resumeUsed, ResumeIdentity: resuming.Identity}, nil
}

func writeHandshakeResponse(conn transport.FrameConn, response protocol.HandshakeResponse) error {
	data, err := json.Marshal(response)
	if err != nil {
		return err
	}
	if len(data) > limits.Handshake {
		return errors.New("key confirmation packet too large")
	}
	if err := conn.WriteMessage(transport.TextMessage, data); err != nil {
		return fmt.Errorf("write handshake resp: %w", err)
	}
	return nil
}
