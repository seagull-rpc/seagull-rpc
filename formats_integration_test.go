package seagull_test

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type flateDriver struct{ created, closed, encoded, decoded atomic.Int64 }

func (*flateDriver) ID() string { return "fixture-flate" }
func (d *flateDriver) New() (compression.Codec, error) {
	d.created.Add(1)
	return &flateCodec{driver: d}, nil
}

type flateCodec struct{ driver *flateDriver }

func (c *flateCodec) Compress(data []byte) ([]byte, error) {
	c.driver.encoded.Add(1)
	var out bytes.Buffer
	w, e := flate.NewWriter(&out, flate.BestSpeed)
	if e != nil {
		return nil, e
	}
	if _, e = w.Write(data); e != nil {
		_ = w.Close()
		return nil, e
	}
	if e = w.Close(); e != nil {
		return nil, e
	}
	return out.Bytes(), nil
}
func (c *flateCodec) Decompress(data []byte, limit int) ([]byte, error) {
	c.driver.decoded.Add(1)
	r := flate.NewReader(bytes.NewReader(data))
	defer r.Close()
	b, e := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if e == nil && len(b) > limit {
		return nil, fmt.Errorf("decoded size exceeds limit")
	}
	return b, e
}
func (c *flateCodec) Close() error { c.driver.closed.Add(1); return nil }

type countingJSON struct {
	jsoncodec.Serializer
	marshals, unmarshals atomic.Int64
	uploadStreams        atomic.Int64
}

func (s *countingJSON) Marshal(m serialization.Envelope) ([]byte, error) {
	s.marshals.Add(1)
	return s.Serializer.Marshal(m)
}
func (s *countingJSON) Unmarshal(b []byte) (serialization.Envelope, error) {
	s.unmarshals.Add(1)
	return s.Serializer.Unmarshal(b)
}

func (s *countingJSON) UnmarshalResult(m *rpc.Message, v any) error {
	err := s.Serializer.UnmarshalResult(m, v)
	if state, ok := v.(*protocol.UploadState); ok && err == nil && state.Stream {
		s.uploadStreams.Add(1)
	}
	return err
}

type memoryStorage struct {
	mu   sync.Mutex
	data []byte
}
type memoryPending struct {
	bytes.Buffer
	owner *memoryStorage
	hash  string
}

func (s *memoryStorage) Begin(_ context.Context, m protocol.UploadMeta) (server.PendingFile, error) {
	return &memoryPending{owner: s, hash: m.Hash}, nil
}
func (p *memoryPending) Commit(context.Context) (protocol.StoredFile, error) {
	p.owner.mu.Lock()
	defer p.owner.mu.Unlock()
	p.owner.data = bytes.Clone(p.Bytes())
	return protocol.StoredFile{Hash: p.hash}, nil
}
func (p *memoryPending) Abort(context.Context) error { return nil }

type formatValue struct {
	Data   []byte
	Number uint64
}

func TestCustomFormatsWSAndQUIC(t *testing.T) {
	for _, migrate := range []bool{false, true} {
		t.Run(fmt.Sprintf("migration=%t", migrate), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			pub, priv, e := ed25519.GenerateKey(rand.Reader)
			if e != nil {
				t.Fatal(e)
			}
			wsServer := ws.New(ws.Config{ID: "ws"})
			host := httptest.NewServer(wsServer.Handle())
			defer host.Close()
			ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
			providers := []transport.Provider{wsServer}
			clients := []transport.Provider{ws.New(ws.Config{ID: "ws", URL: "ws" + strings.TrimPrefix(host.URL, "http")})}
			if migrate {
				providers = append(providers, quic.New(ice))
				clients = append(clients, quic.New(ice))
			}
			registry := rpc.NewRegistry()
			rpc.Bind(registry, "Fixture.Echo", func(_ rpc.Request, q *formatValue, out *formatValue) error { *out = *q; return nil })
			rpc.BindStream(registry, "Fixture.Stream", func(_ rpc.Request, q *formatValue, r io.Reader, out *formatValue) error {
				b, e := io.ReadAll(r)
				out.Data = b
				out.Number = q.Number
				return e
			})
			ds, dc := new(flateDriver), new(flateDriver)
			fs, fc := new(countingJSON), new(countingJSON)
			storage := new(memoryStorage)
			srv, e := server.New(storage, seagull.NewServer(seagull.ServerConfig{Providers: providers, SignPriv: priv, KeyID: "fixture", Priorities: map[string]int{"ws": 1, "ice": 2}}))
			if e != nil {
				t.Fatal(e)
			}
			seen := make(chan *server.Session, 1)
			e = srv.Start(ctx, server.Config{Registry: registry, Serializer: fs, Compressor: ds, Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }, OnSession: func(s *server.Session) { seen <- s }})
			if e != nil {
				t.Fatal(e)
			}
			cli, e := client.New(seagull.NewClient(seagull.ClientConfig{Providers: clients, SignPub: pub, KeyID: "fixture"}))
			if e != nil {
				t.Fatal(e)
			}
			defer func() {
				_ = cli.Close()
				_ = srv.Close()
				deadline := time.Now().Add(2 * time.Second)
				for (ds.created.Load() != ds.closed.Load() || dc.created.Load() != dc.closed.Load()) && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if ds.created.Load() != ds.closed.Load() || dc.created.Load() != dc.closed.Load() {
					t.Errorf("codec leak server=%d/%d client=%d/%d", ds.created.Load(), ds.closed.Load(), dc.created.Load(), dc.closed.Load())
				}
			}()
			if e = cli.Start(ctx, client.Config{Serializer: fc, Compressor: dc}); e != nil {
				t.Fatal(e)
			}
			initial := cli.Session()
			var remote *server.Session
			select {
			case remote = <-seen:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if migrate {
				for cli.Session().Stats().Transport != "ice" || remote.Stats().Transport != "ice" {
					select {
					case <-ctx.Done():
						t.Fatal("QUIC migration did not finish")
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			if cli.Session() != initial || initial.ID() != remote.ID() {
				t.Fatal("migration changed the RPC session")
			}
			value := formatValue{Data: bytes.Repeat([]byte{0, 128, 255}, 4096), Number: 9007199254740993}
			var out formatValue
			if e = cli.Call(ctx, "Fixture.Echo", value, &out); e != nil || out.Number != value.Number || !bytes.Equal(out.Data, value.Data) {
				t.Fatalf("echo %v %+v", e, out)
			}
			if migrate {
				stream, e := cli.OpenStream(ctx, "Fixture.Stream", value)
				if e != nil {
					t.Fatal(e)
				}
				if _, e = stream.Write(value.Data); e != nil {
					t.Fatal(e)
				}
				if e = stream.CloseWrite(); e != nil {
					t.Fatal(e)
				}
				out = formatValue{}
				if e = stream.Result(&out); e != nil || out.Number != value.Number || !bytes.Equal(out.Data, value.Data) {
					t.Fatalf("stream: %v", e)
				}
			}
			if fs.marshals.Load() == 0 || fs.unmarshals.Load() == 0 || fc.marshals.Load() == 0 || fc.unmarshals.Load() == 0 {
				t.Fatal("custom JSON unused")
			}
			if migrate {
				data := make([]byte, 64<<10)
				if _, e = rand.Read(data); e != nil {
					t.Fatal(e)
				}
				uploadCtx, stop := context.WithTimeout(ctx, 4*time.Second)
				defer stop()
				if _, e = cli.Upload(uploadCtx, client.UploadOptions{Size: int64(len(data))}, bytes.NewReader(data)); e != nil {
					t.Fatalf("JSON QUIC upload: %v", e)
				}
				if fc.uploadStreams.Load() == 0 {
					t.Fatal("upload did not negotiate a QUIC stream")
				}
				storage.mu.Lock()
				matches := bytes.Equal(storage.data, data)
				storage.mu.Unlock()
				if !matches {
					t.Fatal("upload content differs")
				}
			}
			if ds.encoded.Load() == 0 || ds.decoded.Load() == 0 || dc.encoded.Load() == 0 || dc.decoded.Load() == 0 {
				t.Fatalf("custom compression unused server=%d/%d client=%d/%d", ds.encoded.Load(), ds.decoded.Load(), dc.encoded.Load(), dc.decoded.Load())
			}
		})
	}
}

type alternateFlate struct{ *flateDriver }

func (alternateFlate) ID() string { return "fixture-other" }
func TestCustomFormatMismatchBeforeAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name       string
		serializer bool
	}{{"serializer", true}, {"compression", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			pub, priv, e := ed25519.GenerateKey(rand.Reader)
			if e != nil {
				t.Fatal(e)
			}
			wsServer := ws.New(ws.Config{})
			host := httptest.NewServer(wsServer.Handle())
			defer host.Close()
			srv, e := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{wsServer}, SignPriv: priv, KeyID: "fixture"}))
			if e != nil {
				t.Fatal(e)
			}
			defer srv.Close()
			var authorized atomic.Int64
			d := new(flateDriver)
			e = srv.Start(ctx, server.Config{Serializer: jsoncodec.Serializer{}, Compressor: d, Authorize: func(context.Context, []byte) (server.Authorization, error) {
				authorized.Add(1)
				return server.Authorization{}, nil
			}})
			if e != nil {
				t.Fatal(e)
			}
			cli, e := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), SignPub: pub, KeyID: "fixture"}))
			if e != nil {
				t.Fatal(e)
			}
			defer cli.Close()
			cfg := client.Config{Compressor: new(flateDriver)}
			if !tc.serializer {
				cfg.Serializer = jsoncodec.Serializer{}
				cfg.Compressor = alternateFlate{new(flateDriver)}
			}
			if e = cli.Start(ctx, cfg); e == nil {
				t.Fatal("mismatched format accepted")
			}
			if authorized.Load() != 0 {
				t.Fatal("Authorize ran for incompatible formats")
			}
		})
	}
}
