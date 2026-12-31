package packet_test

import (
	"os"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	. "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// BenchmarkBroadcastEncoding measures just the input to the frame cipher.
// One operation prepares one new publication for 500 recipients. Ordinary
// RPCs use the same codec engines but encode the complete message each time.
func BenchmarkBroadcastEncoding(b *testing.B) {
	dict, err := os.ReadFile("../../protocol/testdata/v5/seagull.dict")
	if err != nil {
		b.Fatal(err)
	}
	const recipients = 500
	for _, mode := range []rpc.CompressionMode{rpc.CompressionOff, rpc.CompressionZstd, rpc.CompressionDictionary} {
		var codec *compress.Codec
		switch mode {
		case rpc.CompressionOff:
			codec = compress.PlainCodec()
		case rpc.CompressionZstd:
			codec, err = compress.New(nil)
		case rpc.CompressionDictionary:
			codec, err = compress.New(dict)
		}
		if err != nil {
			b.Fatal(err)
		}
		defer codec.Close()
		for _, variant := range []string{"individual", "shared"} {
			b.Run(string(mode)+"/"+variant, func(b *testing.B) {
				args := &struct{ Text string }{Text: strings.Repeat("0123456789abcdef", 256)}
				msg := rpc.Message{Func: "Inbox.Receive", Args: args, BudgetUS: 4_000_000}
				// Only steady-state work belongs to the benchmark.
				msg.ID = 1
				if _, _, err := MarshalParts(&msg, codec); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					var content *broadcast.Body
					if variant == "shared" {
						content = oneEvent()
					}
					msg.Broadcast = content
					for i := range recipients {
						msg.ID = uint64(i + 1)
						prefix, body, err := MarshalParts(&msg, codec)
						if err != nil || len(body) == 0 || (len(prefix) != 0) != (content != nil) {
							b.Fatalf("invalid broadcast preparation: %v", err)
						}
					}
				}
				b.ReportMetric(recipients, "recipients/op")
			})
		}
	}
}
