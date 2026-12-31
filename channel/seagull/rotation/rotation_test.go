package rotation

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func key(n int) ed25519.PrivateKey {
	seed := sha256.Sum256([]byte(fmt.Sprintf("rotation test key %d", n)))
	return ed25519.NewKeyFromSeed(seed[:])
}
func pub(k ed25519.PrivateKey) ed25519.PublicKey { return k.Public().(ed25519.PublicKey) }
func chain(t *testing.T, count int) ([]ed25519.PrivateKey, []byte, Signer) {
	t.Helper()
	keys := make([]ed25519.PrivateKey, count+1)
	keys[0] = key(0)
	raw := bytes.Clone(keys[0].Seed())
	signer, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= count; i++ {
		keys[i] = key(i)
		raw, err = signer.Rotate(keys[i])
		if err != nil {
			t.Fatal(err)
		}
		signer, err = Open(raw)
		if err != nil {
			t.Fatal(err)
		}
	}
	return keys, raw, signer
}
func begin(t *testing.T, tr *Trust) *Candidate {
	t.Helper()
	c, err := tr.Begin()
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func equalKey(t *testing.T, got, want ed25519.PublicKey) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("key mismatch: %x != %x", got, want)
	}
}

func TestHistoryAndValidation(t *testing.T) {
	keys, raw, signer := chain(t, 3)
	for i, k := range keys {
		suffix, ok := signer.History.Suffix(base64.StdEncoding.EncodeToString(pub(k)))
		if !ok || len(suffix) != (3-i)*RecordSize {
			t.Fatalf("suffix %d: %d, %v", i, len(suffix), ok)
		}
		if signer.History.Current(pub(k)) != (i == 3) {
			t.Fatalf("current %d", i)
		}
	}
	if _, ok := signer.History.Suffix(base64.StdEncoding.EncodeToString(pub(key(99)))); ok {
		t.Fatal("unknown key accepted")
	}
	if _, err := signer.Rotate(keys[0]); err == nil {
		t.Fatal("accepted reused key")
	}
	cases := map[string]func([]byte) []byte{
		"short seed":         func(b []byte) []byte { return b[:ed25519.SeedSize-1] },
		"truncated record":   func(b []byte) []byte { return b[:len(b)-1] },
		"wrong current seed": func(b []byte) []byte { copy(b, key(42).Seed()); return b },
		"old signature":      func(b []byte) []byte { b[ed25519.SeedSize+recordBody] ^= 1; return b },
		"new signature":      func(b []byte) []byte { b[ed25519.SeedSize+recordBody+ed25519.SignatureSize] ^= 1; return b },
		"skipped version":    func(b []byte) []byte { binary.BigEndian.PutUint32(b[ed25519.SeedSize:], 2); return b },
		"broken link":        func(b []byte) []byte { b[ed25519.SeedSize+RecordSize+4] ^= 1; return b },
		"too large":          func(b []byte) []byte { return make([]byte, MaxFileSize+1) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Open(mutate(bytes.Clone(raw))); err == nil {
				t.Fatal("accepted invalid history")
			}
		})
	}
}

func TestCandidateBatchesAndAuthenticationBoundary(t *testing.T) {
	keys, raw, _ := chain(t, 35)
	store := FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
	trust := NewTrust(pub(keys[0]), store)
	c := begin(t, trust)
	proof := raw[ed25519.SeedSize:]
	if err := c.Extend(proof[:BatchSize]); err != nil {
		t.Fatal(err)
	}
	if err := c.Extend(proof[BatchSize:]); err != nil {
		t.Fatal(err)
	}
	equalKey(t, c.Public(), pub(keys[35]))
	// Merely receiving valid rotation frames is not authentication.
	equalKey(t, begin(t, NewTrust(pub(keys[0]), store)).Public(), pub(keys[0]))
	if err := c.Commit(); err != nil {
		t.Fatal(err)
	}
	equalKey(t, begin(t, NewTrust(pub(keys[0]), store)).Public(), pub(keys[35]))
	for _, invalid := range [][]byte{nil, proof[:1], proof[:BatchSize+RecordSize]} {
		if err := begin(t, NewTrust(pub(keys[0]), nil)).Extend(invalid); err == nil {
			t.Fatalf("accepted proof length %d", len(invalid))
		}
	}
}

func TestCandidateRejectsInvalidAndSkippedRecords(t *testing.T) {
	keys, raw, _ := chain(t, 3)
	proof := raw[ed25519.SeedSize:]
	cases := map[string][]byte{
		"missing first":  bytes.Clone(proof[RecordSize : 2*RecordSize]),
		"missing middle": append(bytes.Clone(proof[:RecordSize]), proof[2*RecordSize:]...),
		"duplicate":      append(bytes.Clone(proof[:RecordSize]), proof[:RecordSize]...),
		"old signature":  bytes.Clone(proof[:RecordSize]),
		"new signature":  bytes.Clone(proof[:RecordSize]),
	}
	cases["old signature"][recordBody] ^= 1
	cases["new signature"][recordBody+ed25519.SignatureSize] ^= 1
	for name, p := range cases {
		t.Run(name, func(t *testing.T) {
			tr := NewTrust(pub(keys[0]), nil)
			c := begin(t, tr)
			if err := c.Extend(p); err == nil {
				t.Fatal("invalid proof accepted")
			}
			if !errors.Is(c.Commit(), ErrInvalid) {
				t.Fatal("a valid prefix of an invalid proof could be committed")
			}
			equalKey(t, begin(t, tr).Public(), pub(keys[0]))
		})
	}
}

func TestCommitRollbackRestartAndConcurrency(t *testing.T) {
	keys, raw, _ := chain(t, 2)
	proof := raw[ed25519.SeedSize:]
	store := FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
	tr := NewTrust(pub(keys[0]), store)
	old := begin(t, tr)
	first := begin(t, tr)
	full := begin(t, tr)
	if err := first.Extend(proof[:RecordSize]); err != nil {
		t.Fatal(err)
	}
	if err := full.Extend(proof); err != nil {
		t.Fatal(err)
	}
	if err := first.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := old.Commit(); !errors.Is(err, ErrRollback) {
		t.Fatalf("stale candidate: %v", err)
	}
	if err := full.Commit(); !errors.Is(err, ErrRollback) {
		t.Fatalf("overlapping stale candidate: %v", err)
	}
	next := begin(t, tr)
	if err := next.Extend(proof[RecordSize:]); err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(); err != nil {
		t.Fatal(err)
	}
	equalKey(t, begin(t, NewTrust(pub(keys[0]), store)).Public(), pub(keys[2]))
	// Many simultaneous handshakes committing the same transition are idempotent.
	concurrent := NewTrust(pub(keys[0]), nil)
	const n = 24
	candidates := make([]*Candidate, n)
	for i := range candidates {
		candidates[i] = begin(t, concurrent)
		if err := candidates[i].Extend(proof); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for _, c := range candidates {
		wg.Add(1)
		go func(c *Candidate) { defer wg.Done(); errs <- c.Commit() }(c)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	equalKey(t, begin(t, concurrent).Public(), pub(keys[2]))
}

func TestFileStoreRejectsConflictingRecordAndTampering(t *testing.T) {
	keys, raw, _ := chain(t, 1)
	record := raw[ed25519.SeedSize:]
	store := FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
	if err := store.Save(pub(keys[0]), record); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(pub(keys[0]), record); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Clone(record)
	changed[len(changed)-1] ^= 1
	if err := store.Save(pub(keys[0]), changed); !errors.Is(err, ErrRollback) {
		t.Fatalf("conflict: %v", err)
	}
	other := FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
	if err := other.Save(pub(keys[0]), changed); err != nil {
		t.Fatal(err)
	}
	if _, err := NewTrust(pub(keys[0]), other).Begin(); err == nil {
		t.Fatal("tampered cache trusted")
	}
}

func TestResetDoesNotTrustOldBuild(t *testing.T) {
	keys, raw, _ := chain(t, 1)
	store := FileStore{Dir: filepath.Join(t.TempDir(), "trust")}
	oldTrust := NewTrust(pub(keys[0]), store)
	c := begin(t, oldTrust)
	if err := c.Extend(raw[ed25519.SeedSize:]); err != nil {
		t.Fatal(err)
	}
	if err := c.Commit(); err != nil {
		t.Fatal(err)
	}
	reset := key(100)
	server, err := Open(reset.Seed())
	if err != nil {
		t.Fatal(err)
	}
	stale := begin(t, NewTrust(pub(keys[0]), store))
	if _, ok := server.History.Suffix(stale.Known()); ok {
		t.Fatal("reset server accepted old build trust")
	}
	fresh := begin(t, NewTrust(pub(reset), store))
	equalKey(t, fresh.Public(), pub(reset))
	if _, ok := server.History.Suffix(fresh.Known()); !ok {
		t.Fatal("reset build rejected")
	}
}

func TestTrustRejectsRetiredKeyAcrossHandshakes(t *testing.T) {
	keys, raw, _ := chain(t, 2)
	tr := NewTrust(pub(keys[0]), nil)
	c := begin(t, tr)
	if err := c.Extend(raw[ed25519.SeedSize:]); err != nil {
		t.Fatal(err)
	}
	if err := c.Commit(); err != nil {
		t.Fatal(err)
	}

	// A validly signed third edge may not return to an earlier trust anchor.
	body := binary.BigEndian.AppendUint32(nil, 3)
	body = append(body, pub(keys[2])...)
	body = append(body, pub(keys[0])...)
	payload := append([]byte(domain), body...)
	proof := append(body, ed25519.Sign(keys[2], payload)...)
	proof = append(proof, ed25519.Sign(keys[0], payload)...)
	attempt := begin(t, tr)
	if err := attempt.Extend(proof); err != nil {
		t.Fatal(err)
	}
	if err := attempt.Commit(); !errors.Is(err, ErrRollback) {
		t.Fatalf("retired key: %v", err)
	}
	equalKey(t, begin(t, tr).Public(), pub(keys[2]))
}
