package wire

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/packet"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type Channel struct {
	scope             *observe.Scope
	transport         string
	compression       *compress.Codec
	decoder           *compress.Codec
	compressionMu     sync.RWMutex
	compressionClosed bool
	conn              transport.FrameConn
	frames            protection.Channel
	formats           Formats
	writeToken        chan struct{}
	closeOnce         sync.Once
	closeHook         func() bool
	readLimit         int
}

type NotSentError struct{ Err error }

func (e NotSentError) Error() string { return e.Err.Error() }
func (e NotSentError) Unwrap() error { return e.Err }
func (e NotSentError) NotSent() bool { return true }

func (c *Channel) SetReadLimit(n int) {
	c.readLimit = n
	c.conn.SetReadLimit(int64(n) + protection.MaxOverhead + 1)
}

// Observe is called once before publishing the channel to readers and writers.
func (c *Channel) Observe(scope *observe.Scope, transport string) {
	c.scope, c.transport = scope, transport
}

func (c *Channel) ReadMessage(msg *rpc.Message) error {
	kind, payload, err := c.conn.ReadMessage()
	if err != nil {
		return err
	}
	if kind != transport.BinaryMessage {
		return errors.New("expected an encrypted binary frame")
	}
	if len(payload) > c.readLimit+1+protection.MaxOverhead {
		return errors.New("protected frame exceeds the channel limit")
	}
	if c.scope != nil {
		msg.Timing = &observe.Frame{Scope: c.scope, Transport: c.transport, First: time.Now()}
	}
	plain, err := c.Open(payload)
	if msg.Timing != nil {
		msg.Timing.End("open", msg.Timing.First, len(payload), len(plain))
	}
	if err != nil {
		return err
	}
	c.compressionMu.RLock()
	defer c.compressionMu.RUnlock()
	return packet.Unmarshal(plain, msg, c.readLimit, c.formats.Serializer, c.decoder)
}

// WriteBootstrap encodes the authenticated hello, ready and buffer attach
// before the receiving side has selected the application formats.
func (c *Channel) WriteBootstrap(msg *rpc.Message) error {
	return c.writeMessage(msg, true)
}

func (c *Channel) WriteMessage(msg *rpc.Message) error {
	return c.writeMessage(msg, false)
}

func (c *Channel) writeMessage(msg *rpc.Message, bootstrap bool) error {
	f := msg.Timing
	if f != nil {
		f.Transport = c.transport
		if f.Flight != nil {
			f.End("send.wait", f.First, 0, 0)
		}
	}
	ctx := msg.Context
	if ctx == nil {
		ctx = context.Background()
	}
	waiting := f.Start()
	select {
	case <-ctx.Done():
		return NotSentError{ctx.Err()}
	case <-c.writeToken:
	}
	f.End("writer.wait", waiting, 0, 0)
	defer func() { c.writeToken <- struct{}{} }()
	if err := ctx.Err(); err != nil {
		return NotSentError{err}
	}
	if msg.BudgetUS > 0 {
		if deadline, ok := ctx.Deadline(); ok {
			msg.BudgetUS = min(msg.BudgetUS, max(1, time.Until(deadline).Microseconds()))
		}
	}
	c.compressionMu.RLock()
	format, compression := c.formats.Serializer, c.compression
	if bootstrap {
		format, compression = bootstrapFormats.Serializer, bootstrapCompression
	}
	prefix, plain, err := packet.MarshalParts(msg, format, compression)
	c.compressionMu.RUnlock()
	if err != nil {
		return NotSentError{err}
	}
	// Failed ordered deliveries terminate the subscription. Keep their
	// original context active through the write, including socket deadlines.
	if msg.Broadcast == nil && msg.BudgetUS != 0 && msg.StreamID == 0 && msg.ID != 0 && msg.Func != "" {
		// A short application deadline must not interrupt a frame shared
		// with unrelated RPCs. Abort before committing, or finish this
		// bounded write and send cancellation in order on the same channel.
		if err := ctx.Err(); err != nil {
			return NotSentError{err}
		}
		msg.FinishEncoding()
		ctx = context.Background()
	}
	sealing := f.Start()
	payload, err := c.sealParts(prefix, plain)
	f.End("seal", sealing, len(prefix)+len(plain), len(payload))
	if err != nil {
		return NotSentError{err}
	}
	if len(payload) > len(prefix)+len(plain)+protection.MaxOverhead || len(payload) > limits.Encrypted {
		return errors.New("protection driver exceeded the frame size limit")
	}
	deadline := time.Now().Add(15 * time.Second)
	if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	if err := c.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	if ctx.Done() == nil {
		return c.writeFrame(payload, f)
	}
	callbackDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = c.conn.Close(); close(callbackDone) })
	defer func() {
		if !stop() {
			<-callbackDone
		}
	}()
	return c.writeFrame(payload, f)
}

// writeFrame measures handoff to the selected provider, not remote delivery.
func (c *Channel) writeFrame(payload []byte, f *observe.Frame) error {
	if f == nil {
		return c.conn.WriteMessage(transport.BinaryMessage, payload)
	}
	before := observe.BeforeWrite(c.conn)
	started := f.BeginWrite()
	err := c.conn.WriteMessage(transport.BinaryMessage, payload)
	f.End("frame.write", started, len(payload), 0)
	before.Record(f, started)
	return err
}

func (c *Channel) ValueDecoder() rpc.ValueDecoder { return c.formats.Serializer }

func (c *Channel) UnmarshalArgs(m *rpc.Message, args any) error {
	return c.formats.Serializer.UnmarshalArgs(m, args)
}
func (c *Channel) UnmarshalResult(m *rpc.Message, result any) error {
	return c.formats.Serializer.UnmarshalResult(m, result)
}
func (c *Channel) Close() error {
	var err error
	c.closeOnce.Do(func() {
		if c.closeHook != nil {
			c.closeHook()
		}
		err = errors.Join(c.conn.Close(), CloseProtection(c.frames))
		c.compressionMu.Lock()
		c.compressionClosed = true
		encoder, decoder := c.compression, c.decoder
		c.compressionMu.Unlock()
		err = errors.Join(err, encoder.Close())
		if decoder != encoder {
			err = errors.Join(err, decoder.Close())
		}
	})
	return err
}

func (c *Channel) Frame() transport.FrameConn { return c.conn }
func (c *Channel) SetCloseHook(h func() bool) { c.closeHook = h }

// Seal encrypts a bounded payload with the channel's outgoing frame cipher.
func (c *Channel) Seal(payload []byte) ([]byte, error) { return c.frames.Seal(payload) }

// Open checks an incoming frame against the channel's authentication and replay state.
func (c *Channel) Open(frame []byte) ([]byte, error) {
	plain, err := c.frames.Open(frame)
	if err != nil {
		return nil, err
	}
	if len(plain) > c.readLimit+1 {
		return nil, errors.New("plaintext frame exceeds the channel limit")
	}
	return plain, nil
}

// DictionaryHash returns the negotiated dictionary hash for this channel.
func (c *Channel) DictionaryHash() string {
	c.compressionMu.RLock()
	defer c.compressionMu.RUnlock()
	return c.compression.Hash()
}

// PrepareDictionary enables dictionary decoding while the writer keeps its previous
// mode. The decoder still accepts frames sent without a dictionary.
func (c *Channel) PrepareDictionary(dictionary []byte) error {
	c.compressionMu.Lock()
	defer c.compressionMu.Unlock()
	if !c.compression.Enabled() || c.formats.Compressor != nil {
		return errors.New("channel does not use Zstandard")
	}
	if c.compressionClosed {
		return errors.New("dictionary channel closed")
	}
	hash := compress.DictionaryHash(dictionary)
	if hash == "" {
		return errors.New("empty channel dictionary")
	}
	if c.decoder.Hash() == hash {
		return nil
	}
	if c.decoder.Hash() != "" {
		return errors.New("channel dictionary already installed")
	}
	decoder, err := compress.New(dictionary)
	if err != nil {
		return err
	}
	c.decoder = decoder
	return nil
}

// ActivateDictionary enables the writer after the peer confirms its decoder is ready.
func (c *Channel) ActivateDictionary(hash string) error {
	c.compressionMu.Lock()
	defer c.compressionMu.Unlock()
	if c.compressionClosed || hash == "" || c.decoder.Hash() != hash {
		return errors.New("channel dictionary not ready")
	}
	if c.compression != c.decoder {
		c.compression.Close()
		c.compression = c.decoder
	}
	return nil
}

// Dictionary returns a copy of the prepared dictionary so upload streams can keep a
// fixed mode.
func (c *Channel) Dictionary(hash string) ([]byte, error) {
	c.compressionMu.RLock()
	defer c.compressionMu.RUnlock()
	if hash == "" {
		return nil, nil
	}
	if c.compressionClosed || c.decoder.Hash() != hash {
		return nil, errors.New("missing upload stream dictionary")
	}
	return c.decoder.Dictionary(), nil
}

// CompressionStats reports the active algorithm and negotiated dictionary hash.
func (c *Channel) CompressionStats() rpc.CompressionStat {
	c.compressionMu.RLock()
	defer c.compressionMu.RUnlock()
	if !c.compression.Enabled() {
		return rpc.CompressionStat{Known: true, Algorithm: "off"}
	}
	algorithm := c.compression.ID()
	if algorithm == string(rpc.CompressionDictionary) {
		algorithm = string(rpc.CompressionZstd)
	}
	return rpc.CompressionStat{Known: true, Enabled: true, Algorithm: algorithm, DictionaryHash: c.compression.Hash()}
}
