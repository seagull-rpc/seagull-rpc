package server

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	messagepack "github.com/v-grabko1999/seagull-rpc/internal/packet/testutil"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestQUICRepeatedStreamContextRejectsReplay(t *testing.T) {
	ctx, client, server := uploadFixture(t, true, &diskStorage{root: t.TempDir()}, UploadConfig{})
	session := client.Session()
	channelID, err := activePeerChannel(session, ctx)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("abcdef"))
	var state protocol.UploadState
	if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "replay-proof", Meta: protocol.UploadMeta{Hash: contentID([]byte("abcdef")), Size: 6, SHA256: sum[:]}, ChannelID: channelID}, &state); err != nil {
		t.Fatal(err)
	}

	channel, _ := sessionEngine(session).Channel(channelID)
	codec := channel.Codec.(*wire.Channel)

	header := protocol.UploadStreamHeader{ID: state.ID, Generation: state.Generation, StreamID: "same-stream"}
	plain, err := messagepack.Marshal(&rpc.Message{Func: protocol.ControlFileChunk, ID: 1, Args: protocol.UploadChunk{ID: state.ID, Generation: state.Generation, Data: []byte("abc")}})
	if err != nil {
		t.Fatal(err)
	}
	var replay []byte
	server.mu.Lock()
	manager := server.sessions[session.ID()].uploads
	server.mu.Unlock()
	transfer, err := manager.lookup(state.ID)
	if err != nil {
		t.Fatal(err)
	}
	checkOffset := func() {
		t.Helper()
		transfer.mu.Lock()
		defer transfer.mu.Unlock()
		if transfer.offset != 3 {
			t.Fatalf("upload offset after rejection = %d, want 3", transfer.offset)
		}
	}
	var responseSeqs []uint64
	for attempt := 0; attempt < 2; attempt++ {
		data, _ := json.Marshal(header)
		frame, err := codec.Frame().(transport.BoundStreamMux).OpenBoundStream(ctx, data)
		if err != nil {
			t.Fatal(err)
		}
		upload, err := codec.UploadCipher(frame, header, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { upload.Close() })
		if attempt == 0 {
			replay, err = upload.Seal(plain)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := frame.WriteMessage(2, replay); err != nil {
			// The server can reject the second stream from its header
			// before the client finishes writing the body.
			var canceled *quic.StreamError
			if attempt == 1 && errors.As(err, &canceled) && canceled.Remote && canceled.ErrorCode == 0 {
				checkOffset()
				return
			}
			t.Fatal(err)
		}
		frame.SetReadDeadline(time.Now().Add(time.Second))
		_, encrypted, err := frame.ReadMessage()
		if err != nil {
			if attempt == 1 && errors.Is(err, io.EOF) {
				checkOffset()
				return
			}
			t.Fatal(err)
		}
		responseSeqs = append(responseSeqs, binary.BigEndian.Uint64(encrypted[2:10]))
		decoded, err := upload.Open(encrypted)
		if err != nil {
			t.Fatal(err)
		}
		var response rpc.Message
		if err := messagepack.Unmarshal(decoded, &response); err != nil {
			t.Fatal(err)
		}
		if response.Error != nil {
			if attempt == 1 {
				checkOffset()
				return
			}
			t.Fatal(response.Error)
		}
		upload.Close()
		deadline := time.Now().Add(time.Second)
		for {
			transfer.mu.Lock()
			closed := transfer.streamID == ""
			transfer.mu.Unlock()
			if closed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("stream not released")
			}
			time.Sleep(time.Millisecond)
		}
	}
	transfer.mu.Lock()
	offset := transfer.offset
	transfer.mu.Unlock()
	t.Fatalf("same ciphertext accepted twice; response nonce sequences=%v, offset=%d (duplicate was not appended)", responseSeqs, offset)
}
