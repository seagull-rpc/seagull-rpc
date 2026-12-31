package listen

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestTrickleICECandidateRoutingAndOfferIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	offer := newOffer(ctx, protocol.Control{
		Kind: "prepare", Profile: "webrtc", ChannelID: "ice-1", Epoch: 4,
	}, time.Second)
	defer offer.cancel()
	s := &Session{offer: offer}

	valid := []byte(`{"candidate":"candidate:1 1 udp 1 127.0.0.1 40000 typ host","sdpMid":"0"}`)
	s.handleControl(protocol.Control{
		Kind: "ice-candidate", ChannelID: "stale", Epoch: 4, Data: valid,
	})
	s.handleControl(protocol.Control{
		Kind: "ice-candidate", ChannelID: "ice-1", Epoch: 3, Data: valid,
	})
	select {
	case <-offer.iceCandidates:
		t.Fatal("accepted stale candidate")
	default:
	}

	s.handleControl(protocol.Control{
		Kind: "ice-candidate", ChannelID: "ice-1", Epoch: 4, Data: valid,
	})
	select {
	case got := <-offer.iceCandidates:
		if !bytes.Equal(got, valid) {
			t.Fatalf("candidate changed: %s", got)
		}
	default:
		t.Fatal("candidate was lost")
	}
	if offer.ctx.Err() != nil {
		t.Fatal("valid Trickle ICE cancelled offer")
	}
}

func TestTrickleICERejectsOversizedAndOverflowedCandidates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, tc := range []struct {
		name      string
		oversized bool
	}{
		{"oversized", true}, {"queue-overflow", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offer := newOffer(ctx, protocol.Control{
				Kind: "prepare", Profile: "webrtc", ChannelID: "ice", Epoch: 1,
			}, time.Second)
			defer offer.cancel()
			s := &Session{offer: offer}
			data := []byte("candidate")
			if tc.oversized {
				data = bytes.Repeat([]byte("x"), maxTrickleCandidateBytes+1)
			}
			attempts := 1
			if !tc.oversized {
				attempts = cap(offer.iceCandidates) + 1
			}
			for i := 0; i < attempts; i++ {
				s.handleControl(protocol.Control{
					Kind: "ice-candidate", ChannelID: "ice", Epoch: 1, Data: data,
				})
			}
			select {
			case <-offer.ctx.Done():
			default:
				t.Fatal("invalid or overflowed ICE queue did not cancel negotiation")
			}
		})
	}
}
