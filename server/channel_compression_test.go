package server

import (
	"context"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type formatListener struct{ options channel.ServerOptions }

func (l *formatListener) Listen(_ context.Context, o channel.ServerOptions) error {
	l.options = o
	return nil
}

func (*formatListener) Close() error { return nil }

func TestChannelOwnsCompression(t *testing.T) {
	for _, tc := range []struct {
		name       string
		registry   *rpc.Registry
		mode       rpc.CompressionMode
		dictionary string
	}{
		{"client default", rpc.NewRegistry(), "", ""},
		{"node default", rpc.NewNodeControlRegistry(), "", ""},
		{"driver format", rpc.NewRegistry(), "native", "sample"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener := new(formatListener)
			settings := rpc.Compression{Mode: tc.mode, Dictionary: []byte(tc.dictionary)}
			srv, err := New(nil, listener, settings)
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			clear(settings.Dictionary)
			if err := srv.Start(t.Context(), Config{
				Registry:  tc.registry,
				Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil },
			}); err != nil {
				t.Fatal(err)
			}
			got := listener.options
			if got.Compression != tc.mode || string(got.Dictionary) != tc.dictionary || got.NodeControl != tc.registry.IsNodeControl() {
				t.Fatalf("mode=%q dictionary=%q node=%v", got.Compression, got.Dictionary, got.NodeControl)
			}
		})
	}
}
