// Package diagnostics benchmarks individual client components in isolation.
package diagnostics

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	messagepack "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

var benchmarkSink any
var stages = []string{"Copy", "MessagePackEncode", "MessagePackDecode", "Compress", "Decompress", "AEADEncrypt", "AEADDecrypt", "SecureFrameRoundtrip", "WireEncode", "WireDecode", "CodecRoundtrip"}

type record struct {
	ID       int
	Name     string
	Quantity int
}
type records struct{ Rows []record }
type binaryPayload struct{ Data []byte }
type envelope struct {
	ID    uint64     `msgpack:"id"`
	Func  string     `msgpack:"fn"`
	Args  any        `msgpack:"args"`
	Error *rpc.Error `msgpack:"error"`
}

// fixture uses the same xorshift32 generator and record layout as the browser suite.
func fixture(kind string, size int) ([]byte, any) {
	data := make([]byte, size)
	seed := uint32(0x12345678)
	for i := range data {
		seed ^= seed << 13
		seed ^= seed >> 17
		seed ^= seed << 5
		data[i] = byte(seed)
		if kind == "repeated" {
			data[i] = byte(i % 17)
		}
	}
	if kind == "records" {
		rows := make([]record, size/128)
		for i := range rows {
			rows[i] = record{i, "Матеріал для ізольованого benchmark", i % 100}
		}
		return data, records{rows}
	}
	return data, binaryPayload{data}
}

func clientStages(t testing.TB, kind string, size int) (map[string]func() (any, error), int) {
	t.Helper()
	data, payload := fixture(kind, size)
	var dictionary []byte
	var err error
	if path := os.Getenv("SEAGULL_BENCH_DICTIONARY"); path != "" {
		dictionary, err = os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	compression, err := compress.New(dictionary)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = compression.Close() })
	raw := envelope{1, "Benchmark.Echo", payload, nil}
	packed, err := msgpack.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	compressed, err := compression.Compress(packed)
	if err != nil {
		t.Fatal(err)
	}
	root := make([]byte, 32)
	if _, err = rand.Read(root); err != nil {
		t.Fatal(err)
	}
	tx, err := secureframe.New(root, "seagull-channel", false)
	if err != nil {
		t.Fatal(err)
	}
	rx, err := secureframe.New(root, "seagull-channel", true)
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(root)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, aead.NonceSize())
	header := make([]byte, 10)
	ciphertext := aead.Seal(nil, nonce, packed, header)
	var sequence uint64
	message := &rpc.Message{ID: 1, Func: "Benchmark.Echo", Args: payload}
	decodeWire := func(encoded []byte) (any, error) {
		var received rpc.Message
		if err := messagepack.UnmarshalLimitWithCompression(encoded, &received, limits.Message, compression); err != nil {
			return nil, err
		}
		// This stage includes the Go reader's deferred decoding of typed arguments.
		if kind == "records" {
			var result records
			err := messagepack.UnmarshalArgs(&received, &result)
			return result, err
		}
		var result binaryPayload
		err := messagepack.UnmarshalArgs(&received, &result)
		return result, err
	}
	encoded, err := messagepack.MarshalWithCompression(message, compression)
	if err != nil {
		t.Fatal(err)
	}
	received, err := decodeWire(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if kind == "records" {
		if len(received.(records).Rows) != size/128 {
			t.Fatal("incomplete records")
		}
	} else if !bytes.Equal(received.(binaryPayload).Data, data) {
		t.Fatal("incomplete binary payload")
	}
	check, err := tx.Seal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := rx.Open(check)
	if err != nil || !bytes.Equal(opened, encoded) {
		t.Fatalf("invalid cryptographic round trip: %v", err)
	}
	return map[string]func() (any, error){
		"Copy":              func() (any, error) { return append([]byte(nil), data...), nil },
		"MessagePackEncode": func() (any, error) { return msgpack.Marshal(raw) },
		"MessagePackDecode": func() (any, error) { var out envelope; err := msgpack.Unmarshal(packed, &out); return out, err },
		"Compress":          func() (any, error) { return compression.Compress(packed) },
		"Decompress":        func() (any, error) { return compression.DecompressLimit(compressed, limits.Message) },
		"AEADEncrypt": func() (any, error) {
			sequence++
			binary.BigEndian.PutUint64(nonce[4:], sequence)
			return aead.Seal(nil, nonce, packed, header), nil
		},
		"AEADDecrypt": func() (any, error) { return aead.Open(nil, make([]byte, 12), ciphertext, header) },
		"SecureFrameRoundtrip": func() (any, error) {
			frame, err := tx.Seal(encoded)
			if err != nil {
				return nil, err
			}
			return rx.Open(frame)
		},
		"WireEncode": func() (any, error) { return messagepack.MarshalWithCompression(message, compression) },
		"WireDecode": func() (any, error) { return decodeWire(encoded) },
		"CodecRoundtrip": func() (any, error) {
			out, err := messagepack.MarshalWithCompression(message, compression)
			if err != nil {
				return nil, err
			}
			frame, err := tx.Seal(out)
			if err != nil {
				return nil, err
			}
			plain, err := rx.Open(frame)
			if err != nil {
				return nil, err
			}
			return decodeWire(plain)
		},
	}, len(packed)
}

func TestIsolatedClientStages(t *testing.T) {
	data, _ := fixture("random", 4096)
	if !bytes.Equal(data[:8], []byte{165, 163, 196, 152, 136, 77, 29, 41}) {
		t.Fatal("Go and browser fixtures differ")
	}
	for _, kind := range []string{"random", "repeated", "records"} {
		t.Run(kind, func(t *testing.T) {
			ops, _ := clientStages(t, kind, 4096)
			for _, stage := range stages {
				for n := 0; n < 3; n++ {
					if out, err := ops[stage](); err != nil || out == nil {
						t.Fatalf("%s: %v", stage, err)
					}
				}
			}
		})
	}
}

func BenchmarkClientStages(b *testing.B) {
	sizes := []int{4096, 16384, 32768, 65536}
	if raw := os.Getenv("SEAGULL_BENCH_SIZES"); raw != "" {
		sizes = nil
		for _, part := range strings.Split(raw, ",") {
			value, err := strconv.Atoi(part)
			if err != nil || value < 1024 || value > 65536 {
				b.Fatal("invalid benchmark size")
			}
			sizes = append(sizes, value)
		}
	}
	warm := 100 * time.Millisecond
	if raw := os.Getenv("SEAGULL_BENCH_WARM_MS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 0 || value > 10000 {
			b.Fatal("invalid warmup")
		}
		warm = time.Duration(value) * time.Millisecond
	}
	for _, kind := range []string{"random", "repeated", "records"} {
		for _, size := range sizes {
			b.Run(fmt.Sprintf("%s/%dKiB", kind, size/1024), func(b *testing.B) {
				ops, logicalBytes := clientStages(b, kind, size)
				for _, stage := range stages {
					b.Run(stage, func(b *testing.B) {
						op := ops[stage]
						for until := time.Now().Add(warm); time.Now().Before(until); {
							if _, err := op(); err != nil {
								b.Fatal(err)
							}
						}
						// Copy counts raw bytes. Other stages report throughput in
						// plaintext MessagePack bytes.
						workBytes := logicalBytes
						if stage == "Copy" {
							workBytes = size
						}
						b.SetBytes(int64(workBytes))
						b.ReportAllocs()
						b.ResetTimer()
						for n := 0; n < b.N; n++ {
							out, err := op()
							if err != nil {
								b.Fatal(err)
							}
							benchmarkSink = out
						}
						b.StopTimer()
						b.ReportMetric(float64(workBytes), "work-B")
					})
				}
			})
		}
	}
}
