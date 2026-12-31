package client

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// Signal when the caller has joined the measurement and is waiting for its result.
type speedWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *speedWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestSpeedTestSharesTrafficAndCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	left, right := frameCodecPair(t)
	engine := session.New(ctx, session.Config{ID: "speed", Profile: "ws", ChannelID: "channel", Codec: left, DrainTimeout: time.Second})
	link := engine.Connection(false, nil)
	ep := rpc.NewEndpoint(link, nil)
	if err := engine.Bind(ep); err != nil {
		t.Fatal(err)
	}
	sessionCtx, stop := context.WithCancel(engine.Context())
	s := &Session{ctx: sessionCtx, cancel: stop, id: "speed", endpoint: ep, conn: link}
	s.registerSpeedControls()
	engine.Start()
	defer s.Close()
	client := &Client{session: s}
	peer := rpc.NewEndpoint(right, nil)
	defer peer.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	sessionEntered := make(chan struct{})
	var downloads, uploads atomic.Int32
	if err := peer.Controls(drivercontrol.Key{}).SetHandler(protocol.ControlSpeedDownload, func(m *rpc.Message) {
		number := downloads.Add(1)
		if number == 33 {
			close(sessionEntered)
			<-ctx.Done()
			return
		}
		if number == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return
			}
		}
		var request struct{ Size int }
		if err := right.UnmarshalArgs(m, &request); err != nil {
			t.Error(err)
			return
		}
		if request.Size != 256<<10 {
			t.Errorf("download size: %d", request.Size)
			return
		}
		payload := make([]byte, request.Size)
		if err := peer.Controls(drivercontrol.Key{}).Reply(m, &payload, nil); err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := peer.Controls(drivercontrol.Key{}).SetHandler(protocol.ControlSpeedUpload, func(m *rpc.Message) {
		uploads.Add(1)
		var request struct{ Data []byte }
		if err := right.UnmarshalArgs(m, &request); err != nil {
			t.Error(err)
			return
		}
		if len(request.Data) != 256<<10 {
			t.Errorf("upload size: %d", len(request.Data))
			return
		}
		if err := peer.Controls(drivercontrol.Key{}).Reply(m, struct{ Received int }{len(request.Data)}, nil); err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	go func() { _ = peer.Serve() }()
	go ep.Serve()
	leaderCtx, stopLeader := context.WithCancel(ctx)
	defer stopLeader()
	leader := make(chan error, 1)
	go func() { _, err := client.SpeedTest(leaderCtx); leader <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	type outcome struct {
		result SpeedTestResult
		err    error
	}
	results := make(chan outcome, 4)
	for i := 0; i < 4; i++ {
		waiter := &speedWaitContext{Context: ctx, waiting: make(chan struct{})}
		go func() { result, err := client.SpeedTest(waiter); results <- outcome{result, err} }()
		select {
		case <-waiter.waiting:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	stopLeader()
	select {
	case err := <-leader:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("caller cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(release)
	var first SpeedTestResult
	for i := 0; i < 4; i++ {
		select {
		case got := <-results:
			if got.err != nil {
				t.Fatal(got.err)
			}
			if i == 0 {
				first = got.result
			}
			if got.result != first || got.result.BytesPerDirection != 4<<20 || got.result.DownloadMbps <= 0 || got.result.UploadMbps <= 0 {
				t.Fatalf("inconsistent result: %+v", got.result)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if downloads.Load() != 16 || uploads.Load() != 16 {
		t.Fatalf("duplicate traffic: download=%d upload=%d", downloads.Load(), uploads.Load())
	}
	if _, err := client.SpeedTest(ctx); err != nil {
		t.Fatal(err)
	}
	if downloads.Load() != 32 || uploads.Load() != 32 {
		t.Fatal("completed measurement was cached")
	}
	pending := make(chan error, 1)
	go func() { _, err := client.SpeedTest(ctx); pending <- err }()
	select {
	case <-sessionEntered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s.Close()
	select {
	case err := <-pending:
		if err == nil {
			t.Fatal("closed session returned a successful measurement")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
