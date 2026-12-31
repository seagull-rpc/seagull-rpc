package compress

import (
	"bytes"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestDefaultCompressionRequiresNoDictionary(t *testing.T) {
	input := bytes.Repeat([]byte("self-contained RPC payload "), 512)
	frame, err := Compress(input)
	if err != nil {
		t.Fatal(err)
	}
	if frame[0] != flagCompressed {
		t.Fatal("expected a compressed frame")
	}
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	got, err := decoder.DecodeAll(frame[1:], nil)
	if err != nil || !bytes.Equal(got, input) {
		t.Fatalf("default frame requires a dictionary: %v", err)
	}
}
