package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/speedtest"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestServerSpeedTestTracksOnlyActiveCutovers(t *testing.T) {
	for _, mode := range []string{"inactive-close", "switch", "ABA"} {
		t.Run(mode, func(t *testing.T) {
			ctx, client, server := uploadFixture(t, false, &diskStorage{root: t.TempDir()}, UploadConfig{})
			server.mu.Lock()
			peer := server.sessions[client.Session().ID()]
			server.mu.Unlock()
			original, _ := sessionEngine(peer).Active()
			extra, _ := frameCodecPair(t)
			if err := sessionEngine(peer).Add("speed-extra", extra, "webrtc"); err != nil {
				t.Fatal(err)
			}
			var count atomic.Int32
			var limiter speedtest.Limiter
			mutation := make(chan error, 1)
			endpoint := client.Session().Endpoint()
			if err := endpoint.Controls(drivercontrol.Key{}).SetHandler(protocol.ControlSpeedUpload, func(message *rpc.Message) {
				request := *message
				go func() {
					result, err := speedtest.Respond(endpoint, &limiter, &request)
					if count.Add(1) == speedtest.Total/speedtest.Chunk {
						var changeErr error
						if mode == "inactive-close" {
							sessionEngine(peer).Drop("speed-extra", errors.New("closing an inactive test channel"))
						} else {
							changeErr = sessionEngine(peer).Switch("speed-extra")
							if changeErr == nil && mode == "ABA" {
								changeErr = sessionEngine(peer).Switch(original.ID)
							}
						}
						mutation <- changeErr
					}
					_ = endpoint.Controls(drivercontrol.Key{}).Reply(&request, result, err)
				}()
			}); err != nil {
				t.Fatal(err)
			}
			result, err := peer.SpeedTest(ctx)
			select {
			case changeErr := <-mutation:
				if changeErr != nil {
					t.Fatal(changeErr)
				}
			default:
				t.Fatalf("measurement stopped before channel switch: %v", err)
			}
			if mode == "inactive-close" {
				if err != nil {
					t.Fatalf("inactive channel disrupted a successful measurement: %v", err)
				}
				if result.BytesPerDirection != speedtest.Total || result.ToClientMbps <= 0 || result.FromClientMbps <= 0 {
					t.Fatalf("invalid result: %+v", result)
				}
			} else if err == nil || err.Error() != "transport changed during measurement" {
				t.Fatalf("active cutover %s did not reject the result with the expected error: result=%+v error=%v", mode, result, err)
			}
		})
	}
}

func TestInternalSpeedControlsAndPrivateRegistry(t *testing.T) {
	for _, useQUIC := range []bool{false, true} {
		name := "websocket"
		if useQUIC {
			name = "quic"
		}
		t.Run(name, func(t *testing.T) {
			ctx, client, server := uploadFixture(t, useQUIC, &diskStorage{root: t.TempDir()}, UploadConfig{})
			for _, name := range server.config.Registry.MethodNames() {
				if name == "SpeedTest.Upload" || name == "SpeedTest.Download" ||
					len(name) >= len("FileUploader.") && name[:len("FileUploader.")] == "FileUploader." {
					t.Fatalf("public application registry contains library control: %s", name)
				}
			}
			result, err := client.SpeedTest(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if result.BytesPerDirection != 4<<20 || result.DownloadMbps <= 0 || result.UploadMbps <= 0 {
				t.Fatalf("invalid throughput result: %+v", result)
			}
			server.mu.Lock()
			peer := server.sessions[client.Session().ID()]
			server.mu.Unlock()
			reverse, err := peer.SpeedTest(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if reverse.BytesPerDirection != 4<<20 || reverse.ToClientMbps <= 0 || reverse.FromClientMbps <= 0 {
				t.Fatalf("invalid server throughput result: %+v", reverse)
			}
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := peer.SpeedTest(cancelled); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled probe: %v", err)
			}
			var out []byte
			if err := callControl(ctx, client, protocol.ControlSpeedDownload, &SpeedDownloadRequest{Size: -1}, &out); err == nil {
				t.Fatal("negative speed test payload accepted")
			}
			request := &SpeedDownloadRequest{Size: 1}
			if err := client.Call(ctx, protocol.ControlSpeedDownload, request, &out); err == nil {
				t.Fatal("client Call accepted reserved speed control")
			}
			endpoint := client.Session().Endpoint()
			if err := endpoint.Call(protocol.ControlSpeedDownload, request, &out); err == nil {
				t.Fatal("endpoint Call accepted reserved speed control")
			}
			if err := endpoint.CallContext(ctx, protocol.ControlSpeedDownload, request, &out); err == nil {
				t.Fatal("endpoint CallContext accepted reserved speed control")
			}
			if call := <-endpoint.Go(protocol.ControlSpeedDownload, request, &out, nil).Done; call.Error == nil {
				t.Fatal("endpoint Go accepted reserved speed control")
			}
			if _, err := endpoint.CallBatchContext(ctx, []rpc.BatchCall{{Method: protocol.ControlSpeedDownload, Args: request, Reply: &out}}); err == nil {
				t.Fatal("batch accepted reserved speed control")
			}
			if err := client.Call(ctx, "SpeedTest.Download", &SpeedDownloadRequest{Size: 1024}, &out); err == nil {
				t.Fatal("internal speed test reachable through public registry")
			}
			if err := client.Call(ctx, "FileUploader.Exists", &protocol.UploadLookupRequest{}, &protocol.UploadLookupResult{}); err == nil {
				t.Fatal("file upload reachable through public registry")
			}
		})
	}
}

func TestInternalSpeedLimiter(t *testing.T) {
	var limiter speedTestLimiter
	if limiter.Allow(0) || limiter.Allow(MaxSpeedTestChunk+1) {
		t.Fatal("speed probe accepted invalid chunk size")
	}
	for i := 0; i < speedTestBudgetPerMinute/MaxSpeedTestChunk; i++ {
		if !limiter.Allow(MaxSpeedTestChunk) {
			t.Fatalf("premature limit at chunk %d", i)
		}
	}
	if limiter.Allow(1) {
		t.Fatal("unbounded authenticated speed probe")
	}
}

func TestSpeedRunRequiresPermissionAndOnlineEndpoint(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		t.Run(map[bool]string{false: "reader", true: "operator"}[allowed], func(t *testing.T) {
			permission := rpc.AllowOnly("Example.Read")
			if allowed {
				permission.Allow("SpeedTest.Run")
			}
			ctx, client, _ := uploadFixturePermission(t, false, &diskStorage{root: t.TempDir()}, UploadConfig{}, permission)
			result, err := client.ServerSpeedTest(ctx, client.Session().ID())
			if !allowed {
				if err == nil {
					t.Fatal("client without SpeedTest.Run started probe")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if result.ToClientMbps <= 0 || result.FromClientMbps <= 0 {
				t.Fatalf("invalid result: %+v", result)
			}
			if _, err := client.ServerSpeedTest(ctx, "offline"); err == nil {
				t.Fatal("offline target accepted")
			}
		})
	}
}
