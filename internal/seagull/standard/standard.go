// Package standard adapts the existing Seagull frame protection.
package standard

import (
	"errors"
	"fmt"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
)

const ID = "seagull"

var errClosed = errors.New("protected channel closed")

type channel struct {
	mu        sync.RWMutex
	frames    *secureframe.Session
	uploadKey []byte
}

// New creates the existing directional v5 protection for a physical channel.
func New(key []byte, server bool) (protection.Channel, error) {
	frames, err := secureframe.New(key, "seagull-channel", server)
	if err != nil {
		return nil, err
	}
	uploadKey, err := secureframe.Derive(key, "upload-master")
	if err != nil {
		return nil, err
	}
	return &channel{frames: frames, uploadKey: uploadKey}, nil
}

func (c *channel) Seal(payload []byte) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.frames == nil {
		return nil, errClosed
	}
	return c.frames.Seal(payload)
}
func (c *channel) SealParts(prefix, body []byte) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.frames == nil {
		return nil, errClosed
	}
	return c.frames.SealParts(prefix, body)
}
func (c *channel) Open(frame []byte) ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.frames == nil {
		return nil, errClosed
	}
	return c.frames.Open(frame)
}
func (c *channel) Upload(id string, generation uint64, streamID string, server bool) (protection.Channel, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.frames == nil {
		return nil, errClosed
	}
	purpose := fmt.Sprintf("file|%d:%s|%d|%d:%s", len(id), id, generation, len(streamID), streamID)
	key, err := secureframe.Derive(c.uploadKey, purpose)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return New(key, server)
}
func (c *channel) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.uploadKey)
	c.uploadKey = nil
	c.frames = nil
	return nil
}

var _ protection.Channel = (*channel)(nil)
var _ protection.PartsSealer = (*channel)(nil)
var _ protection.UploadOpener = (*channel)(nil)
