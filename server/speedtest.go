package server

import (
	"context"
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/speedtest"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// SpeedDownloadRequest asks the peer to return Size bytes of test data.
type SpeedDownloadRequest = speedtest.DownloadRequest

// SpeedUploadRequest carries one block of test data to the peer.
type SpeedUploadRequest = speedtest.UploadRequest

// SpeedUploadReply reports the number of bytes the peer received.
type SpeedUploadReply = speedtest.UploadReply

// MaxSpeedTestChunk is the maximum size in bytes of one speed test block.
const MaxSpeedTestChunk = speedtest.Chunk
const speedTestBudgetPerMinute = speedtest.Budget

type speedTestLimiter = speedtest.Limiter

// SpeedTestResult reports both directions relative to the initiating server.
type SpeedTestResult = speedtest.ServerResult

// SpeedTest measures the current session from the server. Concurrent callers share one
// measurement. Canceling a context ends only that caller's wait.
func (s *Session) SpeedTest(ctx context.Context) (SpeedTestResult, error) {
	if err := ctx.Err(); err != nil {
		return SpeedTestResult{}, err
	}
	if err := s.ctx.Err(); err != nil {
		return SpeedTestResult{}, err
	}
	pending := s.speedTests.DoChan("speed-test", func() (any, error) {
		measurement, cancel := context.WithTimeout(s.ctx, 45*time.Second)
		defer cancel()
		if !s.speedOutbound.ReserveProbe() {
			return SpeedTestResult{}, errors.New("speed test quota exceeded")
		}
		before := s.Stats()
		if before.PathID == "" {
			return SpeedTestResult{}, errors.New("no active channel")
		}
		value, err := speedtest.Run(measurement, s.Stats().Transport, s.endpoint.Controls(drivercontrol.Key{}).Call)
		if err != nil {
			return SpeedTestResult{}, err
		}
		if after := s.Stats(); after.Epoch != before.Epoch || after.PathID != before.PathID {
			return SpeedTestResult{}, errors.New("transport changed during measurement")
		}
		return SpeedTestResult{Transport: value.Transport, BytesPerDirection: value.BytesPerDirection, ToClientMbps: value.UploadMbps, FromClientMbps: value.DownloadMbps, ToClientDuration: value.UploadDuration, FromClientDuration: value.DownloadDuration}, nil
	})
	select {
	case <-ctx.Done():
		return SpeedTestResult{}, ctx.Err()
	case done := <-pending:
		if err := ctx.Err(); err != nil {
			return SpeedTestResult{}, err
		}
		if err := s.ctx.Err(); err != nil {
			return SpeedTestResult{}, err
		}
		if done.Err != nil {
			return SpeedTestResult{}, done.Err
		}
		return done.Val.(SpeedTestResult), nil
	}
}

// internalSpeedTest starts a server-side measurement for an authorized caller.
func (s *Session) internalSpeedTest(msg *rpc.Message) (any, error) {
	if !s.endpoint.Allows("SpeedTest.Run") {
		return nil, errors.New("permission denied for speed test")
	}
	var req struct{ EndpointID string }
	if err := s.decodeInternal(msg, &req); err != nil {
		return nil, err
	}
	if len(req.EndpointID) == 0 || len(req.EndpointID) > 128 {
		return nil, errors.New("invalid speed test endpoint")
	}
	if s.server == nil {
		return nil, errors.New("server unavailable")
	}
	s.server.mu.Lock()
	target := s.server.sessions[req.EndpointID]
	s.server.mu.Unlock()
	if target == nil {
		return nil, errors.New("session already disconnected")
	}
	ctx, cancel := context.WithTimeout(msg.Context, 45*time.Second)
	defer cancel()
	result, err := target.SpeedTest(ctx)
	if err != nil {
		return nil, err
	}
	return &result, nil
}
