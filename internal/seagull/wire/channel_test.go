package wire

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestChannelDictionaryCutoverKeepsBothDirectionsAndOpenStreamsUsable(t *testing.T) {
	dictionary, err := os.ReadFile("../../../protocol/testdata/v5/seagull.dict")
	if err != nil {
		t.Fatal(err)
	}
	a, b := frameCodecPair(t)
	x, y := frameCodecPair(t)
	plainHash := ""
	header := protocol.UploadStreamHeader{ID: "transfer", Generation: 1, StreamID: "stream", DictionaryHash: &plainHash}
	streamA, err := a.UploadCipher(x.conn, header, true)
	if err != nil {
		t.Fatal(err)
	}
	defer streamA.Close()
	streamB, err := b.UploadCipher(y.conn, header, false)
	if err != nil {
		t.Fatal(err)
	}
	defer streamB.Close()
	value := bytes.Repeat([]byte("seamless compression transition "), 1000)
	transfer := func(sender, receiver *Channel) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- sender.WriteMessage(&rpc.Message{ID: 1, Func: "Service.Echo", Args: string(value)}) }()
		var message rpc.Message
		if err := receiver.ReadMessage(&message); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		var reply string
		if err := receiver.UnmarshalArgs(&message, &reply); err != nil || reply != string(value) {
			t.Fatalf("bytes changed during transition: %v", err)
		}
	}
	if err := b.PrepareDictionary(dictionary); err != nil {
		t.Fatal(err)
	}
	transfer(b, a) // The client decoder is ready. The writer still uses no dictionary.
	if err := a.PrepareDictionary(dictionary); err != nil {
		t.Fatal(err)
	}
	if err := a.ActivateDictionary(compress.DictionaryHash(dictionary)); err != nil {
		t.Fatal(err)
	}
	transfer(a, b) // The activation reply may already use the dictionary.
	transfer(b, a) // Requests encoded before the ACK must remain readable.
	if err := b.ActivateDictionary(compress.DictionaryHash(dictionary)); err != nil {
		t.Fatal(err)
	}
	transfer(a, b)
	transfer(b, a)
	transfer(streamA, streamB)
	transfer(streamB, streamA)
	if streamA.DictionaryHash() != "" || streamB.DictionaryHash() != "" {
		t.Fatal("open upload stream changed mode with its parent channel")
	}
	lateA, lateB := frameCodecPair(t)
	// An empty hash in the header fixes the stream mode even when the peer has
	// activated its dictionary.
	old, err := a.UploadCipher(lateA.conn, header, true)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	peer, err := b.UploadCipher(lateB.conn, header, false)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	transfer(old, peer)
}

func TestChannelPlaintextLimitRejectsCompressedBomb(t *testing.T) {
	server, client := frameCodecPair(t)
	server.SetReadLimit(16 << 10)
	done := make(chan error, 1)
	go func() {
		done <- client.WriteMessage(&rpc.Message{Func: "bootstrap", Args: string(bytes.Repeat([]byte("a"), 1<<20))})
	}()
	var msg rpc.Message
	if err := server.ReadMessage(&msg); err == nil {
		t.Fatal("small encrypted frame inflated past bootstrap limit")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestChannelQueuedCancellationKeepsConnection(t *testing.T) {
	a, b := frameCodecPair(t)
	s := a
	defer s.Close()
	<-a.writeToken
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.WriteMessage(&rpc.Message{ID: 1, Func: "Service.Cancel", Context: ctx}) }()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	a.writeToken <- struct{}{}
	go func() { done <- s.WriteMessage(&rpc.Message{ID: 2, Func: "Service.Next"}) }()
	var msg rpc.Message
	if err := b.ReadMessage(&msg); err != nil {
		t.Fatalf("queued cancellation closed healthy connection: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if msg.ID != 2 {
		t.Fatal("canceled RPC sent later")
	}
}
