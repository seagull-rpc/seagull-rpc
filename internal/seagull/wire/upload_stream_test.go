package wire

import (
	"testing"

	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestUploadKeyContextTupleDoesNotCollide(t *testing.T) {
	a, _ := frameCodecPair(t)
	x, _ := frameCodecPair(t)
	y, _ := frameCodecPair(t)
	first, err := a.UploadCipher(x.conn, protocol.UploadStreamHeader{ID: "x|1", Generation: 1, StreamID: "y"}, false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.UploadCipher(y.conn, protocol.UploadStreamHeader{ID: "x", Generation: 1, StreamID: "1|y"}, true)
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := first.frames.Seal([]byte("cross transfer"))
	if err != nil {
		t.Fatal(err)
	}
	if decoded, err := second.frames.Open(encrypted); err == nil {
		t.Fatalf("distinct accepted transfer/stream tuples have same key: %q", decoded)
	}
}
