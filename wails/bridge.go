// Package wails owns the connection lifecycle for a desktop
// bridge. The application exposes only its typed bindings to the WebView.
package wails

import (
	"errors"
	"sync"
)

// Connection is a comparable desktop client managed by a [Bridge].
// Its zero value denotes an absent connection. Close releases the client.
type Connection interface {
	comparable
	Close()
	// Done reports loss of the connection, independent of session replacement.
	Done() <-chan struct{}
}

// Bridge owns one connection. Its zero value is ready to use.
// The application owns typed RPC calls and streams in its Go code.
type Bridge[C Connection] struct {
	mu         sync.Mutex
	client     C
	generation uint64
}

// Connect replaces the current connection. A later Connect or Close wins
// over a pending dial. Check the generation before applying offline events
// to a view because a new connection may already have been published.
func (b *Bridge[C]) Connect(dial func(uint64) (C, error), offline func(uint64)) (uint64, error) {
	generation := b.detach()
	c, err := dial(generation)
	if err != nil {
		return 0, err
	}
	var zero C
	if c == zero {
		return 0, errors.New("missing connection")
	}
	done := c.Done()
	if done == nil {
		c.Close()
		return 0, errors.New("missing connection close signal")
	}
	b.mu.Lock()
	if generation != b.generation {
		b.mu.Unlock()
		c.Close()
		return 0, errors.New("Connection replaced")
	}
	b.client = c
	b.mu.Unlock()
	go func() {
		<-done
		b.mu.Lock()
		current := b.generation == generation && b.client == c
		if current {
			b.client = zero
		}
		b.mu.Unlock()
		if current {
			c.Close()
			if offline != nil {
				offline(generation)
			}
		}
	}()
	return generation, nil
}

// Close detaches and closes the current connection, if any.
// It also invalidates attempts to connect that are still in progress.
func (b *Bridge[C]) Close() { b.detach() }

func (b *Bridge[C]) detach() uint64 {
	b.mu.Lock()
	b.generation++
	generation := b.generation
	c := b.client
	var zero C
	b.client = zero
	b.mu.Unlock()
	if c != zero {
		c.Close()
	}
	return generation
}

// Current returns the current client or an error if the bridge is offline.
// A concurrent reconnect or close can invalidate the returned client.
func (b *Bridge[C]) Current() (C, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var zero C
	if b.client == zero {
		return zero, errors.New("No connection")
	}
	return b.client, nil
}
