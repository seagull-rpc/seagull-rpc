package session

import (
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestEarlyDrainPreservesPendingReplyAndLease(t *testing.T) {
	old, peer := frameCodecPair(t)
	next, nextPeer := frameCodecPair(t)
	session := newSessionCodec("old", old, 3*time.Second)
	defer session.Close()
	if err := session.add("new", next); err != nil {
		t.Fatal(err)
	}
	blocked := make(chan struct{})
	notifyDone := make(chan error, 1)
	session.mu.Lock()
	session.onDrain = func(id string, epoch uint64) {
		<-blocked
		notifyDone <- session.writeControl(id, &rpc.Message{Func: protocol.ControlRoute, Args: protocol.Control{Kind: "drained", ChannelID: id, Epoch: epoch}})
	}
	session.mu.Unlock()
	release, err := session.hold("old")
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- session.WriteMessage(&rpc.Message{ID: 7, Func: "Example.Wait"}) }()
	var request rpc.Message
	if err := peer.ReadMessage(&request); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	session.peerDrain("old", 9)
	if err := session.switchTo("new", 9); err != nil {
		t.Fatal(err)
	}
	session.mu.Lock()
	initiallyRetained := session.channels["old"] != nil
	session.mu.Unlock()
	if !initiallyRetained {
		t.Fatal("old channel closed with pending request and lease")
	}
	go func() { sent <- peer.WriteMessage(&rpc.Message{ID: 7, Result: "ok"}) }()
	var reply rpc.Message
	if err := session.ReadMessage(&reply); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	var got string
	if err := session.UnmarshalResult(&reply, &got); err != nil || got != "ok" {
		t.Fatalf("reply %q %v", got, err)
	}
	session.mu.Lock()
	retained := session.channels["old"] != nil
	session.mu.Unlock()
	if !retained {
		t.Fatal("old channel closed with live lease")
	}
	release()
	// Send our acknowledgment before closing even if the peer has already acknowledged
	// the drain.
	ack := make(chan error, 1)
	go func() {
		var control rpc.Message
		err := peer.ReadMessage(&control)
		if err == nil && control.Func != protocol.ControlRoute {
			t.Errorf("unexpected control %q", control.Func)
		}
		ack <- err
	}()
	close(blocked)
	select {
	case err := <-notifyDone:
		if err != nil {
			t.Fatalf("drain write interrupted: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("drain notification did not finish")
	}
	select {
	case err := <-ack:
		if err != nil {
			t.Fatalf("drain message not delivered: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("peer did not receive drain confirmation")
	}
	go func() { sent <- session.WriteMessage(&rpc.Message{ID: 8, Func: "Example.Next"}) }()
	if err := nextPeer.ReadMessage(&request); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil || request.ID != 8 {
		t.Fatalf("new channel request %+v %v", request, err)
	}
}
