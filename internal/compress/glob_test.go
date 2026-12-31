package compress

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestCompressKeepsSmallPayloadPlain(t *testing.T) {
	input := bytes.Repeat([]byte{'A'}, compressionThreshold/2)

	encoded, err := Compress(input)
	if err != nil {
		t.Fatalf("Compress returned error: %v", err)
	}
	if len(encoded) != len(input)+1 {
		t.Fatalf("expected one-byte header, got encoded len=%d input len=%d", len(encoded), len(input))
	}
	if encoded[0]&0x01 != 0 {
		t.Fatalf("small payload must not be compressed, flags=%08b", encoded[0])
	}
	if !bytes.Equal(encoded[1:], input) {
		t.Fatal("plain payload changed")
	}

	decoded, err := Decompress(encoded)
	if err != nil {
		t.Fatalf("Decompress returned error: %v", err)
	}
	if !bytes.Equal(decoded, input) {
		t.Fatal("round-trip mismatch")
	}
}

func TestCompressKeepsThresholdPayloadPlain(t *testing.T) {
	input := bytes.Repeat([]byte{'A'}, compressionThreshold)

	encoded, err := Compress(input)
	if err != nil {
		t.Fatalf("Compress returned error: %v", err)
	}
	if encoded[0]&0x01 != 0 {
		t.Fatalf("threshold payload must remain plain, flags=%08b", encoded[0])
	}
	if !bytes.Equal(encoded[1:], input) {
		t.Fatal("threshold payload changed")
	}
}

func TestCompressCompressesLargePayloadWhenSmaller(t *testing.T) {
	input := bytes.Repeat([]byte("repeated-seagull-messagepack-data-"), 512)
	if len(input) <= compressionThreshold {
		t.Fatalf("test payload is too small: %d", len(input))
	}

	encoded, err := Compress(input)
	if err != nil {
		t.Fatalf("Compress returned error: %v", err)
	}
	if encoded[0]&0x01 == 0 {
		t.Fatalf("compressible payload must be marked compressed, flags=%08b", encoded[0])
	}
	if len(encoded) >= len(input)+1 {
		t.Fatalf("compressed frame is not smaller: encoded=%d plain=%d", len(encoded), len(input)+1)
	}

	decoded, err := Decompress(encoded)
	if err != nil {
		t.Fatalf("Decompress returned error: %v", err)
	}
	if !bytes.Equal(decoded, input) {
		t.Fatal("round-trip mismatch")
	}
}

func TestCompressFallsBackToPlainWhenCompressionDoesNotHelp(t *testing.T) {
	input := make([]byte, compressionThreshold+1)
	rng := rand.New(rand.NewSource(1))
	if _, err := rng.Read(input); err != nil {
		t.Fatalf("generate test payload: %v", err)
	}

	encoded, err := Compress(input)
	if err != nil {
		t.Fatalf("Compress returned error: %v", err)
	}
	if encoded[0]&0x01 != 0 {
		t.Fatalf("incompressible payload must fall back to plain, flags=%08b", encoded[0])
	}
	if !bytes.Equal(encoded[1:], input) {
		t.Fatal("fallback payload changed")
	}
}

func TestDecompressRejectsCorruptedCompressedPayload(t *testing.T) {
	_, err := Decompress([]byte{0x01, 0x00, 0x01, 0x02, 0x03})
	if err == nil {
		t.Fatal("expected error for corrupted compressed payload")
	}
}

func TestDecompressRejectsMalformedHeader(t *testing.T) {
	for _, frame := range [][]byte{
		nil,
		{},
		{0x02, 0x01},
	} {
		if _, err := Decompress(frame); err == nil {
			t.Fatalf("expected error for malformed frame %v", frame)
		}
	}
}

func TestDecompressRejectsOversizedOutput(t *testing.T) {
	const limit = 4096
	enc, err := getEncoder()
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{limit - 1, limit, limit + 1} {
		for _, compressed := range []bool{false, true} {
			input := bytes.Repeat([]byte{'A'}, size)
			frame := plainFrame(input)
			if compressed {
				frame = append([]byte{flagCompressed}, enc.EncodeAll(input, nil)...)
			}
			got, err := DecompressLimit(frame, limit)
			if size > limit {
				if err == nil {
					t.Fatalf("size=%d compressed=%v: accepted oversized payload", size, compressed)
				}
			} else if err != nil || !bytes.Equal(got, input) {
				t.Fatalf("size=%d compressed=%v: %v", size, compressed, err)
			}
		}
	}
}

func TestCompressRejectsOversizedInput(t *testing.T) {
	for _, size := range []int{31, 32, 33} {
		_, err := compressPayload(bytes.Repeat([]byte{'A'}, size), 32)
		if (err != nil) != (size > 32) {
			t.Fatalf("size=%d: %v", size, err)
		}
	}
}

func TestDecompressBoundsUnknownSizeAndConcatenatedFrames(t *testing.T) {
	const limit = 4096
	var output bytes.Buffer
	enc, err := zstd.NewWriter(&output, zstd.WithWindowSize(1024))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = enc.Write(bytes.Repeat([]byte{'A'}, limit+1)); err != nil {
		t.Fatal(err)
	}
	if err = enc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = DecompressLimit(append([]byte{flagCompressed}, output.Bytes()...), limit); err == nil {
		t.Fatal("unknown content size bypassed output limit")
	}
	enc2, err := getEncoder()
	if err != nil {
		t.Fatal(err)
	}
	payload := enc2.EncodeAll(bytes.Repeat([]byte{'A'}, 3000), nil)
	frame := append([]byte{flagCompressed}, payload...)
	frame = append(frame, payload...)
	if _, err := DecompressLimit(frame, limit); err == nil {
		t.Fatal("concatenated frames bypassed output limit")
	}
}
