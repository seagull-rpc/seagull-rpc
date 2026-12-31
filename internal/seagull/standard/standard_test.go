package standard_test

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/secureframe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
)

func TestChannelInteroperatesWithExistingFrames(t *testing.T) {
	key := bytes.Repeat([]byte{0x47}, 32)
	current, err := standard.New(key, false)
	if err != nil {
		t.Fatal(err)
	}
	defer current.(io.Closer).Close()
	reference, err := secureframe.New(key, "seagull-channel", true)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := current.(protection.PartsSealer).SealParts([]byte("head"), []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := reference.Open(frame)
	if err != nil || string(plain) != "headbody" {
		t.Fatalf("existing Open: %q %v", plain, err)
	}
	frame, err = reference.Seal([]byte("reply"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err = current.Open(frame)
	if err != nil || string(plain) != "reply" {
		t.Fatalf("adapter Open: %q %v", plain, err)
	}
	if _, err := current.Open(frame); err == nil {
		t.Fatal("accepted repeated frame")
	}
}
func TestUploadInteroperatesWithExistingDerivation(t *testing.T) {
	root := bytes.Repeat([]byte{0x49}, 32)
	parent, err := standard.New(root, false)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.(io.Closer).Close()
	child, err := parent.(protection.UploadOpener).Upload("a|b", 9, "c|d", false)
	if err != nil {
		t.Fatal(err)
	}
	defer child.(io.Closer).Close()
	master, err := secureframe.Derive(root, "upload-master")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(master)
	context := fmt.Sprintf("file|%d:%s|%d|%d:%s", len("a|b"), "a|b", uint64(9), len("c|d"), "c|d")
	key, err := secureframe.Derive(master, context)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(key)
	peer, err := secureframe.New(key, "seagull-channel", true)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := child.Seal([]byte("upload"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := peer.Open(frame)
	if err != nil || string(data) != "upload" {
		t.Fatalf("upload %q %v", data, err)
	}
}
func TestCloseIsIdempotentAndStopsFurtherUse(t *testing.T) {
	c, err := standard.New(bytes.Repeat([]byte{7}, 32), false)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 30; n++ {
				_, _ = c.Seal([]byte("x"))
			}
		}()
	}
	if err := c.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if err := c.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Seal(nil); err == nil {
		t.Fatal("Seal after close succeeded")
	}
	if _, err := c.Open(nil); err == nil {
		t.Fatal("Open after close succeeded")
	}
	if _, err := c.(protection.PartsSealer).SealParts(nil, nil); err == nil {
		t.Fatal("SealParts after close succeeded")
	}
	if _, err := c.(protection.UploadOpener).Upload("id", 1, "stream", false); err == nil {
		t.Fatal("Upload after close succeeded")
	}
	if _, err := standard.New([]byte{1}, false); err == nil {
		t.Fatal("accepted short key")
	}
}
