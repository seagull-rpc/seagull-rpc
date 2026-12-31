package protocol

// HybridVersion changes the authenticated handshake only. Frame and control formats remain v5.
const HybridVersion = 6

// HandshakeRequest carries the client's ephemeral public key, nonce, and timestamp. The
// nonce and timestamp form part of the signed context.
type HandshakeRequest struct {
	// TrustedKey is the last verified signing key, never a client credential.
	TrustedKey     string `json:"trusted_key,omitempty"`
	MLKEMPublicKey string `json:"mlkem_public_key,omitempty"`
	// CompressionDictionaryHash offers the dictionary's SHA-256 digest. An empty value
	// offers no dictionary.
	CompressionDictionaryHash string `json:"compression_dictionary_hash,omitempty"`
	Version                   int    `json:"version"`
	Type                      string `json:"type"`
	ClientEphemeralPub        string `json:"client_ephemeral_pub"`
	ClientNonce               string `json:"client_nonce"`
	Timestamp                 int64  `json:"timestamp"`
	// Optional single-use resumption proof for Go and TypeScript WebSocket clients.
	ResumptionID    string `json:"resumption_id,omitempty"`
	ResumptionProof string `json:"resumption_proof,omitempty"`
}

// HandshakeResponse carries the server's ephemeral public key, nonce, key ID,
// signature, and timestamp. The signature covers both peers' ephemeral keys, nonces and
// timestamps, and the server key ID.
type HandshakeResponse struct {
	// KeyProof contains only public, dual-signed transitions after TrustedKey.
	KeyProof        []byte `json:"key_proof,omitempty"`
	MLKEMCiphertext string `json:"mlkem_ciphertext,omitempty"`
	MLDSASignature  string `json:"mldsa_signature,omitempty"`
	// CompressionDictionaryHash confirms the offered dictionary or indicates a
	// mismatch.
	CompressionDictionaryHash string `json:"compression_dictionary_hash,omitempty"`
	Version                   int    `json:"version"`
	Type                      string `json:"type"`
	ServerEphemeralPub        string `json:"server_ephemeral_pub"`
	ServerNonce               string `json:"server_nonce"`
	ServerKeyID               string `json:"server_key_id"`
	Signature                 string `json:"signature"`
	ResumptionAccepted        bool   `json:"resumption_accepted,omitempty"`
	Timestamp                 int64  `json:"timestamp"`
}
