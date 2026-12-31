package secureframe

import (
	"bytes"
	"encoding/binary"
	"math"
	"sort"
	"sync"
	"testing"
)

func framePair(t *testing.T, context string) (*Session, *Session) {
	t.Helper()
	root := bytes.Repeat([]byte{'k'}, 32)
	a, err := New(root, context, false)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(root, context, true)
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

func TestFrameRejectsReplayReflectionAndTampering(t *testing.T) {
	a, b := framePair(t, "ws")
	frame, err := a.Seal([]byte("compressed payload"))
	if err != nil {
		t.Fatal(err)
	}
	altered := bytes.Clone(frame)
	altered[9] ^= 1
	if _, err := b.Open(altered); err == nil {
		t.Fatal("accepted a modified header")
	}
	if _, err := a.Open(frame); err == nil {
		t.Fatal("accepted a reflected frame")
	}
	got, err := b.Open(frame)
	if err != nil || string(got) != "compressed payload" {
		t.Fatalf("valid frame: %v", err)
	}
	if _, err := b.Open(frame); err == nil {
		t.Fatal("accepted replay")
	}
	other, err := New(bytes.Repeat([]byte{'z'}, 32), "ws", true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Open(frame); err == nil {
		t.Fatal("accepted data from a previous session")
	}
	_, otherPath := framePair(t, "quic|attempt-2")
	if _, err := otherPath.Open(frame); err == nil {
		t.Fatal("key not separated by purpose or attempt")
	}
}

func TestFrameSequenceConcurrentWrites(t *testing.T) {
	a, b := framePair(t, "ws")
	var wg sync.WaitGroup
	frames := make(chan []byte, 100)
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f, e := a.Seal([]byte{1})
			if e != nil {
				t.Error(e)
				return
			}
			frames <- f
		}()
	}
	wg.Wait()
	close(frames)
	all := make([][]byte, 0, 100)
	for f := range frames {
		all = append(all, f)
	}
	sort.Slice(all, func(i, j int) bool {
		return binary.BigEndian.Uint64(all[i][2:10]) < binary.BigEndian.Uint64(all[j][2:10])
	})
	for _, f := range all {
		if _, err := b.Open(f); err != nil {
			t.Fatal(err)
		}
	}
	a.sendSeq = math.MaxUint64
	if _, err := a.Seal([]byte{1}); err == nil {
		t.Fatal("allowed sequence wraparound")
	}
}

func TestFramePaddingChangesWireLength(t *testing.T) {
	a, b := framePair(t, "ws")
	sizes := make(map[int]bool)
	for i := 0; i < 64; i++ {
		f, e := a.Seal([]byte("same"))
		if e != nil {
			t.Fatal(e)
		}
		sizes[len(f)] = true
		got, e := b.Open(f)
		if e != nil || string(got) != "same" {
			t.Fatalf("padding roundtrip: %v", e)
		}
	}
	if len(sizes) < 2 {
		t.Fatal("padding did not affect ciphertext length")
	}
}

func TestFrameRejectsAuthenticatedInvalidPadding(t *testing.T) {
	a, b := framePair(t, "ws")
	header := make([]byte, 10)
	header[0] = Version
	header[1] = a.sendDirection
	binary.BigEndian.PutUint64(header[2:], 1)
	nonce := make([]byte, 12)
	binary.BigEndian.PutUint64(nonce[4:], 1)
	body := make([]byte, 4)
	binary.BigEndian.PutUint32(body, 100)
	f := a.tx.Seal(header, nonce, body, header)
	if _, err := b.Open(f); err == nil {
		t.Fatal("accepted invalid authenticated length")
	}
}

func TestDirectAttemptsAndPurposesRejectSubstitution(t *testing.T) {
	for _, context := range []string{"quic|attempt-2", "direct-auth|attempt-1", "ws"} {
		sender, _ := framePair(t, "quic|attempt-1")
		_, receiver := framePair(t, context)
		f, err := sender.Seal([]byte("same payload"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := receiver.Open(f); err == nil {
			t.Fatalf("cross-context substitution: %s", context)
		}
	}
}

func TestSealPartsKeepsCommonBodyImmutable(t *testing.T) {
	a, b := framePair(t, "test-shared")
	shared := bytes.Repeat([]byte("event"), 1024)
	before := bytes.Clone(shared)
	for _, prefix := range [][]byte{nil, {2, 7}, {2, 8, 9}} {
		frame, err := a.SealParts(prefix, shared)
		if err != nil {
			t.Fatal(err)
		}
		got, err := b.Open(frame)
		if err != nil || !bytes.Equal(got, append(bytes.Clone(prefix), before...)) {
			t.Fatalf("split envelope did not round trip: %v", err)
		}
		if !bytes.Equal(before, shared) {
			t.Fatal("shared event was mutated")
		}
	}
}
