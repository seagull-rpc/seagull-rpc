// Package speedtest measures the active RPC channel within fixed limits for both roles.
package speedtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

const Chunk = 256 << 10
const Total = 4 << 20
const Budget = 32 << 20

// Result reports application throughput from the initiator's perspective.
type Result struct {
	Transport                        string
	BytesPerDirection                int64
	DownloadMbps, UploadMbps         float64
	DownloadDuration, UploadDuration time.Duration
}
type DownloadRequest struct{ Size int }
type UploadRequest struct{ Data []byte }
type UploadReply struct{ Received int }

// Limiter bounds the total probe traffic for one authorized session.
type Limiter struct {
	mu    sync.Mutex
	since time.Time
	bytes int
}

func (l *Limiter) Allow(n int) bool {
	if n < 1 || n > Chunk {
		return false
	}
	return l.reserve(n)
}

// ReserveProbe reserves traffic in both directions for a full server measurement.
func (l *Limiter) ReserveProbe() bool { return l.reserve(2 * Total) }

func (l *Limiter) reserve(n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.since.IsZero() || now.Sub(l.since) > time.Minute {
		l.since, l.bytes = now, 0
	}
	if l.bytes+n > Budget {
		return false
	}
	l.bytes += n
	return true
}

// Respond handles correlated framework controls without invoking the application
// registry.
func Respond(endpoint *rpc.Endpoint, limiter *Limiter, msg *rpc.Message) (any, error) {
	if msg.ID == 0 {
		return nil, errors.New("speed test requires a correlated request")
	}
	if msg.Func == protocol.ControlSpeedDownload {
		var req DownloadRequest
		if err := endpoint.UnmarshalArgs(msg, &req); err != nil {
			return nil, err
		}
		if !limiter.Allow(req.Size) {
			return nil, errors.New("invalid speed test size or quota exceeded")
		}
		data := make([]byte, req.Size)
		if _, err := rand.Read(data); err != nil {
			return nil, err
		}
		return &data, nil
	}
	var req UploadRequest
	if err := endpoint.UnmarshalArgs(msg, &req); err != nil {
		return nil, err
	}
	if !limiter.Allow(len(req.Data)) {
		return nil, errors.New("invalid speed test size or quota exceeded")
	}
	return UploadReply{Received: len(req.Data)}, nil
}

// Run measures both directions. The caller selects the session and bounds its lifetime.
func Run(ctx context.Context, transport string, call func(context.Context, string, any, any) error) (Result, error) {
	result := Result{Transport: transport, BytesPerDirection: Total}
	var response []byte
	started := time.Now()
	for n := 0; n < Total/Chunk; n++ {
		if err := call(ctx, protocol.ControlSpeedDownload, DownloadRequest{Size: Chunk}, &response); err != nil {
			return Result{}, fmt.Errorf("download measurement: %w", err)
		}
		if len(response) != Chunk {
			return Result{}, errors.New("invalid speed test response size")
		}
	}
	result.DownloadDuration = time.Since(started)
	data := make([]byte, Chunk)
	if _, err := rand.Read(data); err != nil {
		return Result{}, err
	}
	var ack UploadReply
	started = time.Now()
	for n := 0; n < Total/Chunk; n++ {
		if err := call(ctx, protocol.ControlSpeedUpload, UploadRequest{Data: data}, &ack); err != nil {
			return Result{}, fmt.Errorf("upload measurement: %w", err)
		}
		if ack.Received != Chunk {
			return Result{}, errors.New("incomplete speed test transfer")
		}
	}
	result.UploadDuration = time.Since(started)
	result.DownloadMbps = float64(Total*8) / result.DownloadDuration.Seconds() / 1e6
	result.UploadMbps = float64(Total*8) / result.UploadDuration.Seconds() / 1e6
	return result, nil
}

// ServerResult gives the transfer rates from the server’s perspective.
type ServerResult struct {
	Transport                            string
	BytesPerDirection                    int64
	ToClientMbps, FromClientMbps         float64
	ToClientDuration, FromClientDuration time.Duration
}
