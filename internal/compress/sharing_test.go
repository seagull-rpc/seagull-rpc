package compress

import (
	"bytes"
	"sync"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/limits"
)

func TestPerChannelLifetimeSharedEngines(t *testing.T) {
	dictionary := testDictionary(t)
	changed := bytes.Clone(dictionary)
	changed[len(changed)-1] ^= 1
	open := func(data []byte) *Codec {
		t.Helper()
		c, err := New(data)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	a, b, other := open(dictionary), open(bytes.Clone(dictionary)), open(changed)
	if a == b || a.codec != b.codec || a.codec == other.codec || open(nil).codec != open(nil).codec {
		t.Fatal("incorrect sharing by dictionary digest")
	}
	payload := bytes.Repeat([]byte("RPC broadcast "), 256)
	wire, err := a.Compress(payload)
	if err != nil || wire[0] != flagCompressed {
		t.Fatalf("compress: %v", err)
	}
	a.Close()
	a.Close()
	if _, err := a.Compress(payload); err == nil {
		t.Fatal("closed codec still active")
	}
	output, err := b.DecompressLimit(wire, limits.Message)
	if err != nil || !bytes.Equal(output, payload) {
		t.Fatalf("surviving channel could not decode: %v", err)
	}
	b.Close()
	dictionaries.Lock()
	_, exists := dictionaries.active[a.hash]
	dictionaries.Unlock()
	if exists {
		t.Fatal("dictionary retained after last channel closed")
	}
	if open(dictionary).codec == a.codec {
		t.Fatal("reused a closed encoder")
	}
}

func TestConcurrentChannelsReuseAndReleaseDictionary(t *testing.T) {
	dictionary := testDictionary(t)
	input := bytes.Repeat([]byte("parallel channels "), 128)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 12 {
				c, err := New(dictionary)
				if err != nil {
					t.Error(err)
					return
				}
				frame, err := c.Compress(input)
				if err != nil {
					c.Close()
					t.Error(err)
					return
				}
				got, err := c.DecompressLimit(frame, limits.Message)
				c.Close()
				if err != nil || !bytes.Equal(got, input) {
					t.Errorf("decode: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestPlainCodecRejectsZstdAndPreservesLargeFrames(t *testing.T) {
	c := PlainCodec()
	defer c.Close()
	input := bytes.Repeat([]byte("compressible frame "), 256)
	frame, err := c.Compress(input)
	if err != nil || frame[0] != 0 || !bytes.Equal(frame[1:], input) || c.Enabled() || c.Hash() != "" {
		t.Fatalf("plain frame: %v", err)
	}
	packed, err := Compress(input)
	if err != nil || packed[0] != 1 {
		t.Fatalf("Zstd frame: %v", err)
	}
	if _, err := c.DecompressLimit(packed, limits.Message); err == nil {
		t.Fatal("disabled channel decoded a compressed frame")
	}
	if _, err := c.DecompressLimit(frame, len(input)-1); err == nil {
		t.Fatal("plain frame bypassed size limit")
	}
}
