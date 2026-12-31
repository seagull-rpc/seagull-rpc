// Package broadcast owns the immutable data shared by a single fan-out.
// It never stores an endpoint, a codec, a request context or ciphertext.
package broadcast

import "sync"

// Bytes memoizes a transformation including its error. The first writer
// supplies the function, but the closure is never retained after it runs.
type Bytes struct {
	once sync.Once
	data []byte
	err  error
}

func (v *Bytes) Get(build func() ([]byte, error)) (data []byte, reused bool, err error) {
	built := false
	v.once.Do(func() {
		built = true
		v.data, v.err = build()
	})
	return v.data, !built, v.err
}

// Item stores one event in each requested serialization format. The same
// item can belong to different batches as recipients drain their queues.
type Item struct {
	formats variants[string]
}

func (i *Item) Format(id string) *Bytes { return i.formats.get(id) }

// Body represents exactly one ordered sequence of events. Peers can share
// its encoded contents when their formats and compression settings match.
type Body struct {
	Items   []*Item
	formats variants[string]
	encoded variants[encoding]
}

type encoding struct {
	format, codec, hash string
}

func (b *Body) Format(id string) *Bytes { return b.formats.get(id) }

// EncodedVariant uses the full dictionary hash for the selected channel.
// A channel may have changed since the caller queued this message.
func (b *Body) EncodedVariant(format, codec, hash string) *Bytes {
	return b.encoded.get(encoding{format, codec, hash})
}

// Most groups have one configuration. Publish its key once so that matching
// readers never need a map or a lock. Keep other formats independent.
type variants[K comparable] struct {
	once  sync.Once
	key   K
	first Bytes

	mu    sync.Mutex
	other map[K]*Bytes
}

func (v *variants[K]) get(key K) *Bytes {
	v.once.Do(func() { v.key = key })
	if v.key == key {
		return &v.first
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if b := v.other[key]; b != nil {
		return b
	}
	if v.other == nil {
		v.other = make(map[K]*Bytes)
	}
	b := new(Bytes)
	v.other[key] = b
	return b
}
