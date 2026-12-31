package compress

import (
	"bytes"
	"errors"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/compression"
)

type driver struct {
	codec compression.Codec
	err   error
}

func (d *driver) ID() string                      { return "custom" }
func (d *driver) New() (compression.Codec, error) { return d.codec, d.err }

type testCodec struct {
	err      error
	closeErr error
	closes   int
	oversize bool
}

func (c *testCodec) Compress(b []byte) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	return b[:1], nil
}
func (c *testCodec) Decompress(b []byte, n int) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	if c.oversize {
		return make([]byte, n+1), nil
	}
	return bytes.Repeat(b, 4), nil
}
func (c *testCodec) Close() error { c.closes++; return c.closeErr }
func TestCustomDriver(t *testing.T) {
	var nilDriver *driver
	if _, e := NewDriver(nilDriver); e == nil {
		t.Fatal("nil driver")
	}
	var nilCodec *testCodec
	if _, e := NewDriver(&driver{codec: nilCodec}); e == nil {
		t.Fatal("nil codec")
	}
	sentinel := errors.New("failure")
	bad := &testCodec{closeErr: sentinel}
	if _, e := NewDriver(&driver{codec: bad, err: sentinel}); !errors.Is(e, sentinel) || bad.closes != 1 {
		t.Fatal(e, bad.closes)
	}
	c := &testCodec{}
	codec, e := NewDriver(&driver{codec: c})
	if e != nil {
		t.Fatal(e)
	}
	frame, e := codec.Compress([]byte("abcd"))
	if e != nil || !bytes.Equal(frame, []byte{1, 'a'}) {
		t.Fatal(frame, e)
	}
	out, e := codec.DecompressLimit(frame, 4)
	if e != nil || string(out) != "aaaa" {
		t.Fatal(string(out), e)
	}
	c.oversize = true
	if _, e = codec.DecompressLimit(frame, 4); e == nil {
		t.Fatal("oversized output")
	}
	c.err = sentinel
	if _, e = codec.Compress([]byte("abcd")); !errors.Is(e, sentinel) {
		t.Fatal(e)
	}
	c.closeErr = sentinel
	if e = codec.Close(); !errors.Is(e, sentinel) {
		t.Fatal(e)
	}
	if e = codec.Close(); !errors.Is(e, sentinel) || c.closes != 1 {
		t.Fatal(e, c.closes)
	}
}

type expanding struct{}

func (expanding) Compress(b []byte) ([]byte, error)      { return append(bytes.Clone(b), 1), nil }
func (expanding) Decompress([]byte, int) ([]byte, error) { return nil, errors.New("bad input") }
func TestCustomFallbackAndErrors(t *testing.T) {
	c, e := NewDriver(&driver{codec: expanding{}})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	for _, payload := range [][]byte{nil, []byte("x")} {
		frame, e := c.Compress(payload)
		if e != nil || frame[0] != 0 || !bytes.Equal(frame[1:], payload) {
			t.Fatalf("frame=%x err=%v", frame, e)
		}
	}
	if _, e = c.DecompressLimit([]byte{1, 2}, 8); e == nil || e.Error() != "bad input" {
		t.Fatal(e)
	}
	if _, e = c.DecompressLimit([]byte{2}, 8); e == nil {
		t.Fatal("unknown flag")
	}
}
