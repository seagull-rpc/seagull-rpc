package client

import (
	"context"
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/speedtest"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// SpeedTestResult reports the throughput of the active encrypted channel.
type SpeedTestResult = speedtest.Result

// SpeedTest measures the active encrypted channel without file I/O. Concurrent callers
// on one session share a measurement. Canceling a caller's context stops only that
// caller's wait. A measurement ends after 45 seconds or when the session ends. Results
// are discarded after delivery.
func (b *Client) SpeedTest(ctx context.Context) (SpeedTestResult, error) {
	if err := ctx.Err(); err != nil {
		return SpeedTestResult{}, err
	}
	s := b.Session()
	if s == nil {
		return SpeedTestResult{}, errors.New("missing Seagull session")
	}
	if err := s.ctx.Err(); err != nil {
		return SpeedTestResult{}, err
	}
	pending := s.speedTests.DoChan("speed-test", func() (any, error) {
		measurementCtx, cancel := context.WithTimeout(s.ctx, 45*time.Second)
		defer cancel()
		return s.measureSpeed(measurementCtx)
	})
	select {
	case <-ctx.Done():
		return SpeedTestResult{}, ctx.Err()
	case completed := <-pending:
		if err := ctx.Err(); err != nil {
			return SpeedTestResult{}, err
		}
		if err := s.ctx.Err(); err != nil {
			return SpeedTestResult{}, err
		}
		if completed.Err != nil {
			return SpeedTestResult{}, completed.Err
		}
		return completed.Val.(SpeedTestResult), nil
	}
}

// measureSpeed runs one measurement on the captured logical session.
func (s *Session) measureSpeed(ctx context.Context) (SpeedTestResult, error) {
	return speedtest.Run(ctx, s.Stats().Transport, s.endpoint.Controls(drivercontrol.Key{}).Call)
}

// registerSpeedControls lets the server initiate a speed test for this session.
func (s *Session) registerSpeedControls() {
	for _, name := range []string{protocol.ControlSpeedDownload, protocol.ControlSpeedUpload} {
		_ = s.endpoint.Controls(drivercontrol.Key{}).SetCorrelatedHandler(name, func(message *rpc.Message) {
			var result any
			err := message.Context.Err()
			if err == nil {
				result, err = speedtest.Respond(s.endpoint, &s.speedLimiter, message)
			}
			_ = s.endpoint.Controls(drivercontrol.Key{}).Reply(message, result, err)
		})
	}
}

// ServerSpeedTestResult gives rates from the server’s perspective.
type ServerSpeedTestResult = speedtest.ServerResult

// ServerSpeedTest asks the server to measure its connection to an online
// session. The caller needs the SpeedTest.Run permission.
func (b *Client) ServerSpeedTest(ctx context.Context, endpointID string) (ServerSpeedTestResult, error) {
	s := b.Session()
	if s == nil {
		return ServerSpeedTestResult{}, errors.New("no active Seagull session")
	}
	var result ServerSpeedTestResult
	err := s.endpoint.Controls(drivercontrol.Key{}).Call(ctx, protocol.ControlSpeedRun, struct{ EndpointID string }{endpointID}, &result)
	return result, err
}
