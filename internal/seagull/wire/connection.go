package wire

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
)

// Connection carries authenticated metadata up to the point where the caller
// hands the protected connection to a session. It never exposes the session key.
type Connection struct {
	Frames         protection.Channel
	Dictionary     []byte
	ResumeIdentity string
	ResumeUsed     bool
}

func Handshake(ctx context.Context, d protection.Driver, conn transport.FrameConn) (*Connection, error) {
	frames, err := d.Handshake(ctx, conn)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, errors.Join(err, CloseProtection(frames))
	}
	if drivercheck.Nil(frames) {
		return nil, errors.New("protection driver did not create a channel")
	}
	return &Connection{Frames: frames}, nil
}

// CloseProtection closes the channel's protection resources when supported.
func CloseProtection(frames protection.Channel) error {
	if closer, ok := frames.(io.Closer); ok && !drivercheck.Nil(frames) {
		return closer.Close()
	}
	return nil
}

func NewChannel(conn transport.FrameConn, key []byte, server bool, dictionary []byte) (*Channel, error) {
	frames, err := standard.New(key, server)
	if err != nil {
		return nil, err
	}
	return bootstrapFormats.NewChannel(conn, frames, dictionary, rpc.CompressionDictionary)
}

var bootstrapFormats = Formats{Serializer: messagepack.Serializer{}, Protection: standard.ID}

// Bootstrap uses a fixed encoding until the authenticated peers confirm formats.
func Bootstrap(conn transport.FrameConn, frames protection.Channel) (*Channel, error) {
	return bootstrapFormats.NewChannel(conn, frames, nil, rpc.CompressionOff)
}

func (f Formats) NewChannel(conn transport.FrameConn, frames protection.Channel, dictionary []byte, mode rpc.CompressionMode) (*Channel, error) {
	if drivercheck.Nil(frames) {
		return nil, errors.New("missing channel protection")
	}
	compression, err := f.newCompression(mode, dictionary)
	if err != nil {
		return nil, errors.Join(err, CloseProtection(frames))
	}
	conn.SetReadLimit(limits.Encrypted)
	_ = conn.SetReadDeadline(time.Time{})
	_ = conn.SetWriteDeadline(time.Time{})
	c := &Channel{
		formats: f, compression: compression, decoder: compression,
		conn: conn, frames: frames, writeToken: make(chan struct{}, 1),
		readLimit: limits.Message,
	}
	c.writeToken <- struct{}{}
	return c, nil
}

// Configure replaces only the bootstrap format, before publishing the channel.
func (c *Channel) Configure(f Formats, mode rpc.CompressionMode, dictionary []byte) error {
	compression, err := f.newCompression(mode, dictionary)
	if err != nil {
		return err
	}
	previous := c.compression
	c.formats, c.compression, c.decoder = f, compression, compression
	return previous.Close()
}

func (c *Channel) sealParts(prefix, body []byte) ([]byte, error) {
	if len(prefix) == 0 {
		return c.frames.Seal(body)
	}
	if s, ok := c.frames.(protection.PartsSealer); ok {
		return s.SealParts(prefix, body)
	}
	plain := make([]byte, 0, len(prefix)+len(body))
	return c.frames.Seal(append(append(plain, prefix...), body...))
}

var bootstrapCompression = compress.PlainCodec()
