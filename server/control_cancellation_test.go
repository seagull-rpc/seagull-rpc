package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

type cancellableLookup struct {
	*diskStorage
	entered chan struct{}
	stopped chan error
}

func (s *cancellableLookup) Exists(ctx context.Context, _, _ string) (bool, error) {
	if SessionFromContext(ctx) == nil {
		return false, errors.New("missing session")
	}
	close(s.entered)
	<-ctx.Done()
	s.stopped <- ctx.Err()
	return false, ctx.Err()
}

func TestFileLookupControlCancellation(t *testing.T) {
	store := &cancellableLookup{diskStorage: &diskStorage{root: t.TempDir()}, entered: make(chan struct{}), stopped: make(chan error, 1)}
	ctx, client, _ := uploadFixture(t, false, store, UploadConfig{})
	callCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		var out protocol.UploadLookupResult
		done <- client.Session().Endpoint().Controls(drivercontrol.Key{}).Call(callCtx, protocol.ControlFileExists, &protocol.UploadLookupRequest{Destination: "test", Hash: "0000000000000000000000000000000000000000"}, &out)
	}()
	select {
	case <-store.entered:
	case <-ctx.Done():
		t.Fatal("lookup did not start")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("caller: %v", err)
	}
	select {
	case err := <-store.stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("storage: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("storage context not cancelled")
	}
	var out ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "alive"}, &out); err != nil || out.Value != "alive" {
		t.Fatalf("session after cancel: %+v %v", out, err)
	}
}
