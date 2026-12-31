package compress

import (
	"errors"
	"fmt"
	"runtime"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// EncodeAll and DecodeAll process independent frames. The CPU count determines the
// number of working buffers regardless of the connection count.
type engine struct {
	dictionary  []byte
	hash        string
	users       int // guarded by dictionaries.Mutex
	encoderOnce sync.Once
	encoder     *zstd.Encoder
	encoderErr  error
	decoderOnce sync.Once
	decoder     *zstd.Decoder
	decoderErr  error
}

func getEncoder() (*zstd.Encoder, error) { return defaultEngine.getEncoder() }
func (c *engine) getEncoder() (*zstd.Encoder, error) {
	c.encoderOnce.Do(func() {
		options := []zstd.EOption{zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(min(runtime.GOMAXPROCS(0), 8)), zstd.WithEncoderCRC(false)}
		if len(c.dictionary) != 0 {
			options = append(options, zstd.WithEncoderDict(c.dictionary))
		}
		c.encoder, c.encoderErr = zstd.NewWriter(nil, options...)
	})
	return c.encoder, c.encoderErr
}

func (c *engine) getDecoder() (*zstd.Decoder, error) {
	c.decoderOnce.Do(func() { c.decoder, c.decoderErr = c.newDecoder(limits.Message) })
	return c.decoder, c.decoderErr
}

func (c *engine) newDecoder(maxSize uint64) (*zstd.Decoder, error) {
	workers := 1
	if maxSize == limits.Message {
		workers = min(runtime.GOMAXPROCS(0), 8)
	}
	options := []zstd.DOption{zstd.WithDecoderConcurrency(workers), zstd.WithDecoderMaxMemory(maxSize), zstd.WithDecoderMaxWindow(maxSize)}
	if len(c.dictionary) != 0 {
		options = append(options, zstd.WithDecoderDicts(c.dictionary))
	}
	return zstd.NewReader(nil, options...)
}

// ValidateDictionary checks the configured Zstandard dictionary before use.
func ValidateDictionary(dictionary []byte) error {
	if len(dictionary) == 0 {
		return nil
	}
	if len(dictionary) > protocol.DictionaryLimit {
		return errors.New("dictionary exceeds the size limit")
	}
	if _, err := zstd.InspectDictionary(dictionary); err != nil {
		return fmt.Errorf("invalid Zstandard dictionary: %w", err)
	}
	return nil
}
func (c *engine) Compress(data []byte) ([]byte, error) {
	enc, err := c.getEncoder()
	if err != nil {
		return nil, err
	}
	return enc.EncodeAll(data, nil), nil
}
func (c *engine) Decompress(payload []byte, maxSize int) ([]byte, error) {
	var dec *zstd.Decoder
	var err error
	if maxSize == limits.Message {
		dec, err = c.getDecoder()
	} else {
		dec, err = c.newDecoder(uint64(maxSize))
		if err == nil {
			defer dec.Close()
		}
	}
	if err != nil {
		return nil, fmt.Errorf("seagull compression: decoder: %w", err)
	}
	decoded, err := dec.DecodeAll(payload, nil)
	if err != nil {
		return nil, fmt.Errorf("seagull compression: invalid payload: %w", err)
	}
	if len(decoded) > maxSize {
		return nil, errors.New("decoded RPC exceeds the limit")
	}
	return decoded, nil
}

var defaultEngine = &engine{}
var dictionaries = struct {
	sync.Mutex
	active map[string]*engine
}{active: make(map[string]*engine)}

func openEngine(dictionary []byte) (*engine, error) {
	if len(dictionary) == 0 {
		return defaultEngine, nil
	}
	hash := DictionaryHash(dictionary)
	dictionaries.Lock()
	defer dictionaries.Unlock()
	e := dictionaries.active[hash]
	if e == nil {
		if err := ValidateDictionary(dictionary); err != nil {
			return nil, err
		}
		e = &engine{dictionary: append([]byte(nil), dictionary...), hash: hash}
		dictionaries.active[hash] = e
	}
	e.users++
	return e, nil
}
func (e *engine) Close() error {
	if e.hash == "" {
		return nil
	}
	dictionaries.Lock()
	e.users--
	last := e.users == 0
	if last {
		delete(dictionaries.active, e.hash)
	}
	dictionaries.Unlock()
	if !last {
		return nil
	}
	var err error
	if e.encoder != nil {
		err = e.encoder.Close()
	}
	if e.decoder != nil {
		e.decoder.Close()
	}
	return err
}
