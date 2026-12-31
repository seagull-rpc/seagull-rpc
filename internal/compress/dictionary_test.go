package compress

import (
	"bytes"
	"encoding/binary"
	"os"
	"testing"
)

func testDictionary(t *testing.T) []byte {
	t.Helper()
	dict, err := os.ReadFile("../../protocol/testdata/v5/seagull.dict")
	if err != nil {
		t.Fatal(err)
	}
	return dict
}

func TestDictionaryCodecUsesExactDictionaryAndCopiesInput(t *testing.T) {
	dict := testDictionary(t)
	codec, err := New(dict)
	if err != nil {
		t.Fatal(err)
	}
	defer codec.Close()
	peer, err := New(dict)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	clear(dict)
	input := bytes.Repeat([]byte("repeated RPC message and dictionary content "), 512)
	frame, err := codec.Compress(input)
	if err != nil || frame[0] != flagCompressed {
		t.Fatalf("dictionary compression: %v", err)
	}
	got, err := peer.DecompressLimit(frame, len(input))
	if err != nil || !bytes.Equal(got, input) {
		t.Fatalf("dictionary round trip: %v", err)
	}
	if _, err := Decompress(frame); err == nil {
		t.Fatal("accepted a dictionary frame without a negotiated dictionary")
	}
	other := testDictionary(t)
	binary.LittleEndian.PutUint32(other[4:8], binary.LittleEndian.Uint32(other[4:8])+1)
	wrong, err := New(other)
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if _, err := wrong.DecompressLimit(frame, len(input)); err == nil {
		t.Fatal("accepted a frame with the wrong dictionary")
	}
}

func TestDictionaryCodecRejectsInvalidDictionaryAndClosedUse(t *testing.T) {
	if _, err := New([]byte("not a Zstandard dictionary")); err == nil {
		t.Fatal("accepted a corrupt dictionary")
	}
	codec, err := New(nil)
	if err != nil {
		t.Fatal(err)
	}
	codec.Close()
	codec.Close()
	if _, err := codec.Compress([]byte("payload")); err == nil {
		t.Fatal("used a closed encoder")
	}
	if _, err := codec.DecompressLimit([]byte{0}, 32); err == nil {
		t.Fatal("used a closed decoder")
	}
}
