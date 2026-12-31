package compress

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
)

const (
	compressionThreshold = 1 * 1024
	flagCompressed       = byte(1 << 0)
	knownFlags           = flagCompressed
)

// Codec belongs to one channel. Close stops that channel and waits for its operations
// to finish.
type Codec struct {
	codec      compression.Codec
	id, hash   string
	dictionary []byte
	threshold  int
	mu         sync.RWMutex
	closed     bool
	closeErr   error
}

var defaultCodec = &Codec{codec: defaultEngine, id: "zstd", threshold: compressionThreshold}

func PlainCodec() *Codec                { return &Codec{id: "off"} }
func (c *Codec) Enabled() bool          { return c.codec != nil }
func (c *Codec) ID() string             { return c.id }
func (c *Codec) Attempts(size int) bool { return c.codec != nil && size > c.threshold }

func Uncompressed(payload []byte) ([]byte, error) {
	if len(payload) > limits.Message {
		return nil, errors.New("RPC payload exceeds the size limit")
	}
	return plainFrame(payload), nil
}

// DictionaryHash returns the SHA-256 digest of a dictionary, or an empty string for an
// empty dictionary.
func DictionaryHash(dictionary []byte) string {
	if len(dictionary) == 0 {
		return ""
	}
	sum := sha256.Sum256(dictionary)
	return hex.EncodeToString(sum[:])
}

// New creates a channel codec with an optional shared Zstandard dictionary.
func New(dictionary []byte) (*Codec, error) {
	e, err := openEngine(dictionary)
	if err != nil {
		return nil, err
	}
	id := "zstd"
	if e.hash != "" {
		id = "zstd-dict"
	}
	return &Codec{codec: e, id: id, hash: e.hash, dictionary: e.dictionary, threshold: compressionThreshold}, nil
}
func NewDriver(d compression.Driver) (*Codec, error) {
	if drivercheck.Nil(d) {
		return nil, errors.New("nil compression driver")
	}
	codec, err := d.New()
	if err != nil {
		if !drivercheck.Nil(codec) {
			if closer, ok := codec.(io.Closer); ok {
				err = errors.Join(err, closer.Close())
			}
		}
		return nil, err
	}
	if drivercheck.Nil(codec) {
		return nil, errors.New("compression driver returned nil codec")
	}
	return &Codec{codec: codec, id: d.ID()}, nil
}

// Hash returns the negotiated dictionary hash, or an empty string.
func (c *Codec) Hash() string { return c.hash }

// Dictionary returns a copy of the dictionary for an upload codec.
func (c *Codec) Dictionary() []byte { return append([]byte(nil), c.dictionary...) }

// Compress tries dictionary-free compression for payloads larger than 1 KiB and keeps
// the smaller representation.
func Compress(bs []byte) ([]byte, error) { return defaultCodec.Compress(bs) }
func compressPayload(bs []byte, maxSize int) ([]byte, error) {
	return defaultCodec.compressPayload(bs, maxSize)
}

// Compress prepends the flags header and uses only the dictionary negotiated for this
// codec.
func (c *Codec) Compress(bs []byte) ([]byte, error) { return c.compressPayload(bs, limits.Message) }

// Attempts reports whether a payload is large enough to try the encoder.
func Attempts(size int) bool { return size > compressionThreshold }

func (c *Codec) compressPayload(bs []byte, maxSize int) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return nil, errors.New("compression codec closed")
	}
	if len(bs) > maxSize {
		return nil, errors.New("RPC payload exceeds the size limit")
	}
	if !c.Attempts(len(bs)) {
		return plainFrame(bs), nil
	}
	compressed, err := c.codec.Compress(bs)
	if err != nil {
		return nil, err
	}
	if len(compressed) >= len(bs) {
		return plainFrame(bs), nil
	}
	return append([]byte{flagCompressed}, compressed...), nil
}

// Decompress reads the flags header and restores a MessagePack payload without a
// dictionary.
func Decompress(bs []byte) ([]byte, error) { return defaultCodec.DecompressLimit(bs, limits.Message) }

// DecompressLimit bounds decoded bootstrap and upload data before allocation.
func DecompressLimit(bs []byte, maxSize int) ([]byte, error) {
	return defaultCodec.DecompressLimit(bs, maxSize)
}

// DecompressLimit accepts frames with this codec's dictionary or no dictionary.
func (c *Codec) DecompressLimit(bs []byte, maxSize int) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return nil, errors.New("compression codec closed")
	}
	if maxSize <= 0 || len(bs) > maxSize+1 {
		return nil, errors.New("RPC frame exceeds the size limit")
	}
	if len(bs) == 0 {
		return nil, errors.New("seagull compression: missing flags header")
	}
	flags := bs[0]
	if flags & ^knownFlags != 0 {
		return nil, fmt.Errorf("seagull compression: unknown flags 0x%02x", flags)
	}
	payload := bs[1:]
	if flags&flagCompressed == 0 {
		return payload, nil
	}
	if c.codec == nil {
		return nil, errors.New("compression disabled for this channel")
	}
	decoded, err := c.codec.Decompress(payload, maxSize)
	if err != nil {
		return nil, err
	}
	if len(decoded) > maxSize {
		return nil, errors.New("decoded RPC exceeds the limit")
	}
	return decoded, nil
}

func plainFrame(bs []byte) []byte {
	frame := make([]byte, 1, len(bs)+1)
	return append(frame, bs...)
}

// Close releases the encoder and decoder after concurrent operations finish.
func (c *Codec) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return c.closeErr
	}
	c.closed = true
	if closer, ok := c.codec.(io.Closer); ok {
		c.closeErr = closer.Close()
	}
	return c.closeErr
}
