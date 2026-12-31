package quic

import (
	"context"
	"errors"
	"testing"
)

func TestCanceledICEGatherReturnsNoMutablePartialInfo(t *testing.T) {
	for i := 0; i < 40; i++ {
		agent, err := newDirectICEAgent(directConfig{BindIP: "127.0.0.1", IncludeLoopback: true}.normalized())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		info, err := gatherLocalICE(ctx, agent)
		agent.Close()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation was ignored: %v", err)
		}
		if info.Ufrag != "" || info.Password != "" || len(info.Candidates) != 0 {
			t.Fatal("canceled gathering returned partial ICE metadata")
		}
	}
}
