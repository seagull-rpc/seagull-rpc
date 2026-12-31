// Package compression defines the extension point for independent RPC frames.
// The channel owns framing, size checks and the decision to send plain bytes.
package compression

// A Driver creates a codec for each authenticated channel. ID names the exact
// wire format, including any parameters that affect decoding. All channels with
// the same ID must accept one another's output, including shared broadcasts.
// A Driver must support concurrent calls. The IDs off, zstd and zstd-dict
// are reserved for the built-in modes.
type Driver interface {
	ID() string
	New() (Codec, error)
}

// A Codec handles independent payloads without framing bytes or stream history.
// It must allow Compress and Decompress to run concurrently. Methods may return
// the input unchanged, but must not mutate it or reuse returned storage.
// If the codec implements io.Closer, the channel closes it after the last use.
type Codec interface {
	Compress(src []byte) ([]byte, error)
	// Decompress must enforce limit while decoding, before allocating the output.
	Decompress(src []byte, limit int) ([]byte, error)
}
