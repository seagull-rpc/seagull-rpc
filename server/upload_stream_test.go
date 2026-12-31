package server

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func uploadStreamFixture(t *testing.T) (*rpcclient.Client, *Session, protocol.UploadState, *wire.Channel) {
	t.Helper()
	ctx, client, server := uploadFixture(t, true, &diskStorage{root: t.TempDir()}, UploadConfig{})
	sum := sha256.Sum256([]byte("abcdef"))
	var state protocol.UploadState

	id := activeChannelID(client.Session())

	if err := callControl(ctx, client, protocol.ControlFileBegin, &protocol.UploadBeginRequest{ID: "stream", Meta: protocol.UploadMeta{Hash: contentID([]byte("abcdef")), Size: 6, SHA256: sum[:]}, ChannelID: id}, &state); err != nil {
		t.Fatal(err)
	}
	first, err := openPeerStream(client.Session(), ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { first.Close() })
	if err := first.WriteMessage(&rpc.Message{Func: protocol.ControlFileChunk, ID: 1, Args: protocol.UploadChunk{ID: state.ID, Generation: state.Generation, Data: []byte("abc")}}); err != nil {
		t.Fatal(err)
	}
	var msg rpc.Message
	if err := first.ReadMessage(&msg); err != nil || msg.Error != nil {
		t.Fatalf("first chunk: %v %+v", err, msg.Error)
	}
	server.mu.Lock()
	ss := server.sessions[client.Session().ID()]
	server.mu.Unlock()
	return client, ss, state, first
}

func TestUploadGenerationHasOneQUICWriter(t *testing.T) {
	client, _, state, _ := uploadStreamFixture(t)
	second, err := openPeerStream(client.Session(), client.Session().Context(), state)
	if err != nil {
		return
	}
	defer second.Close()
	second.Frame().SetReadDeadline(time.Now().Add(time.Second))
	if err := second.WriteMessage(&rpc.Message{Func: protocol.ControlFileChunk, ID: 1, Args: protocol.UploadChunk{ID: state.ID, Generation: state.Generation, Offset: 3, Data: []byte("def")}}); err != nil {
		return
	}
	var msg rpc.Message
	if err := second.ReadMessage(&msg); err == nil && msg.Error == nil {
		t.Fatal("second writer accepted in same generation")
	}
}

func TestDrainWaitsForQUICUploadStream(t *testing.T) {
	_, ss, state, stream := uploadStreamFixture(t)
	newer, _ := frameCodecPair(t)
	sessionEngine(ss).Add("new", newer, "")
	sessionEngine(ss).Switch("new")

	old, ok := sessionEngine(ss).Channel(state.ChannelID)
	if !ok {
		t.Fatal("upload channel missing")
	}
	epoch := old.DrainEpoch

	sessionEngine(ss).PeerDrain(state.ChannelID, epoch)

	old, ok = sessionEngine(ss).Channel(state.ChannelID)

	if !ok || !old.Healthy {
		t.Fatal("drain closed in-flight upload stream")
	}
	stream.Close()
	deadline := time.After(time.Second)
	for {

		old, ok = sessionEngine(ss).Channel(state.ChannelID)

		if !ok {
			return
		}
		select {
		case <-deadline:
			t.Fatal("released upload did not drain")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestOldStreamCleanupCannotReleaseNewGenerationWriter(t *testing.T) {
	transfer := &fileTransfer{generation: 2, streamID: "same-id", closeStream: func() error { return nil }}
	transfer.releaseWriter(channel.Binding{Generation: 1, StreamID: "same-id"})
	if transfer.streamID != "same-id" || transfer.closeStream == nil {
		t.Fatal("old stream cleanup released new generation writer")
	}
}

// A stream call is an application API, even when its first message is a
// library control name. It must not mutate a live upload before failing ready.
func TestOpenStreamCannotSendUploadControl(t *testing.T) {
	for _, useQUIC := range []bool{false, true} {
		t.Run(map[bool]string{false: "websocket", true: "quic"}[useQUIC], func(t *testing.T) {
			ctx, client, server := uploadFixture(t, useQUIC, &diskStorage{root: t.TempDir()}, UploadConfig{})
			id, err := activePeerChannel(client.Session(), ctx)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("abc")
			digest := sha256.Sum256(data)
			var state protocol.UploadState
			begin := &protocol.UploadBeginRequest{ID: "reserved-stream-control", ChannelID: id, Meta: protocol.UploadMeta{Hash: contentID(data), Size: int64(len(data)), SHA256: digest[:]}}
			if err := callControl(ctx, client, protocol.ControlFileBegin, begin, &state); err != nil {
				t.Fatal(err)
			}
			server.mu.Lock()
			session := server.sessions[client.Session().ID()]
			server.mu.Unlock()
			transfer, err := session.uploads.lookup(state.ID)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := client.OpenStream(ctx, protocol.ControlFileChunk, protocol.UploadChunk{ID: state.ID, Generation: state.Generation, Data: data})
			if stream != nil {
				stream.Close()
			}
			if err == nil {
				t.Fatal("reserved control opened as application stream")
			}
			transfer.mu.Lock()
			offset := transfer.offset
			transfer.mu.Unlock()
			if offset != 0 {
				t.Fatalf("rejected stream wrote %d upload bytes", offset)
			}
		})
	}
}
