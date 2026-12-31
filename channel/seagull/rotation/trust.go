package rotation

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"sync"
)

// Store persists public, dual-signed records indexed by the key they replace.
// Load returns nil, nil on a miss. Save must not overwrite a different record.
type Store interface {
	Load(previous ed25519.PublicKey) ([]byte, error)
	Save(previous ed25519.PublicKey, record []byte) error
}

// Trust tracks the currently trusted key across handshakes and channel changes.
// It is safe for concurrent use. Construct it with [NewTrust].
type Trust struct {
	mu      sync.Mutex
	current head
	retired map[string]bool
	store   Store
}

// NewTrust copies the initial pin. If store is nil, accepted transitions
// are kept only for the lifetime of the returned Trust.
func NewTrust(pub ed25519.PublicKey, store Store) *Trust {
	return &Trust{current: head{Key: bytes.Clone(pub)}, store: store}
}

// Begin follows only verified records from the embedded pin or a later,
// already verified head. A cache entry is never an independent trust anchor.
func (t *Trust) Begin() (*Candidate, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.refresh(); err != nil {
		return nil, err
	}
	return &Candidate{trust: t, start: t.current, end: t.current}, nil
}

func (t *Trust) refresh() error {
	if len(t.current.Key) != ed25519.PublicKeySize {
		return ErrInvalid
	}
	if t.store == nil {
		return nil
	}
	for {
		record, err := t.store.Load(bytes.Clone(t.current.Key))
		if err != nil {
			return err
		}
		if record == nil {
			return nil
		}
		next, err := t.current.advance(record)
		if err != nil {
			return err
		}
		if t.retired[pin(next.Key)] {
			return ErrRollback
		}
		t.retire(t.current.Key)
		next.Key = bytes.Clone(next.Key)
		t.current = next
	}
}

func (t *Trust) retire(key ed25519.PublicKey) {
	if t.retired == nil {
		t.retired = make(map[string]bool)
	}
	t.retired[pin(key)] = true
}

// Candidate tracks uncommitted transitions for one handshake. It is not safe
// for concurrent use. Call [Candidate.Commit] after verifying the handshake.
type Candidate struct {
	trust      *Trust
	start, end head
	proof      []byte
	seen       map[string]bool
	invalid    bool
}

// Known returns the base64 public-key pin with which this handshake began.
func (c *Candidate) Known() string { return pin(c.start.Key) }

// Public returns a copy of the candidate's current public key.
func (c *Candidate) Public() ed25519.PublicKey { return bytes.Clone(c.end.Key) }

// Extend verifies and appends proof to the pending transitions. An error
// invalidates the candidate, including any earlier extensions.
func (c *Candidate) Extend(proof []byte) error {
	// A failed batch poisons the entire attempt, including earlier batches.
	if c.invalid {
		return ErrInvalid
	}
	c.invalid = true
	if len(proof) == 0 || len(proof) > BatchSize || len(proof)%RecordSize != 0 || len(c.proof)+len(proof) > MaxRecords*RecordSize {
		return ErrInvalid
	}
	if c.seen == nil {
		c.seen = map[string]bool{pin(c.start.Key): true}
	}
	for i := 0; i < len(proof); i += RecordSize {
		record := proof[i : i+RecordSize]
		next, err := c.end.advance(record)
		if err != nil || c.seen[pin(next.Key)] {
			return ErrInvalid
		}
		c.seen[pin(next.Key)] = true
		next.Key = bytes.Clone(next.Key)
		c.end = next
	}
	c.proof = append(c.proof, proof...)
	c.invalid = false
	return nil
}

// ErrRollback reports a transition to a previous or incompatible key.
var ErrRollback = errors.New("server offered a previous or incompatible RPC key")

// Commit must be called only after the live handshake signature is verified.
func (c *Candidate) Commit() error {
	if c.invalid {
		return ErrInvalid
	}
	t := c.trust
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.refresh(); err != nil {
		return err
	}
	if t.current.Key.Equal(c.end.Key) {
		return nil
	}
	if !t.current.Key.Equal(c.start.Key) {
		return ErrRollback
	}
	for name := range c.seen {
		if t.retired[name] {
			return ErrRollback
		}
	}
	if t.store != nil {
		previous := c.start.Key
		for i := 0; i < len(c.proof); i += RecordSize {
			record := c.proof[i : i+RecordSize]
			if err := t.store.Save(bytes.Clone(previous), bytes.Clone(record)); err != nil {
				return err
			}
			previous = record[4+ed25519.PublicKeySize : recordBody]
		}
	}
	for i := 0; i < len(c.proof); i += RecordSize {
		t.retire(c.proof[i+4 : i+4+ed25519.PublicKeySize])
	}
	t.current = c.end
	if err := t.refresh(); err != nil {
		return err
	}
	if !t.current.Key.Equal(c.end.Key) {
		return ErrRollback
	}
	return nil
}
