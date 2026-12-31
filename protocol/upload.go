package protocol

// UploadStreamHeader binds a stream to an existing upload generation.
type UploadStreamHeader struct {
	DictionaryHash *string `json:"DictionaryHash,omitempty" msgpack:"DictionaryHash,omitempty"`
	ID             string
	Generation     uint64
	StreamID       string
}

// UploadBeginRequest uses a client-generated ID to make Begin idempotent.
type UploadBeginRequest struct {
	ID        string
	Meta      UploadMeta
	ChannelID string
}

// UploadState reports the confirmed offset and negotiated limits.
type UploadState struct {
	ID         string
	Generation uint64
	Offset     int64
	ChunkSize  int
	ChannelID  string
	Stream     bool
	Complete   bool
	File       StoredFile
}

// UploadChunk carries a bounded block from one generation.
type UploadChunk struct {
	ID         string
	Generation uint64
	Offset     int64
	Data       []byte
}

// UploadRequest addresses a transfer in the current authorized session.
type UploadRequest struct {
	ID         string
	Generation uint64
}

// UploadResumeRequest invalidates the previous generation. Reusing a ResumeID is
// idempotent.
type UploadResumeRequest struct {
	ID         string
	ChannelID  string
	ResumeID   string
	Generation uint64
}

// UploadLookupRequest identifies content independently of the transfer ID and
// generation.
type UploadLookupRequest struct {
	Destination string
	Hash        string
}

// UploadLookupResult reports whether the requested content is already stored.
type UploadLookupResult struct{ Exists bool }

// UploadMeta describes the destination, exact size, and digest of a file.
type UploadMeta struct {
	Destination string
	// Hash is the 40-digit hexadecimal SHA-1 digest of the file contents and serves as
	// the stable content ID.
	Hash   string
	Size   int64
	SHA256 []byte
}

// StoredFile describes a file published atomically by the application store.
type StoredFile struct{ Hash string }
