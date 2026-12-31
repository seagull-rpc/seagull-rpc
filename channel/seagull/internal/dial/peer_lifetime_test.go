package dial

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type lifetimeFrame struct {
	done chan struct{}
	once sync.Once
}

func (f *lifetimeFrame) ReadMessage() (int, []byte, error) { <-f.done; return 0, nil, io.EOF }
func (*lifetimeFrame) WriteMessage(int, []byte) error      { return nil }
func (*lifetimeFrame) SetReadLimit(int64)                  {}
func (*lifetimeFrame) SetReadDeadline(time.Time) error     { return nil }
func (*lifetimeFrame) SetWriteDeadline(time.Time) error    { return nil }
func (f *lifetimeFrame) Close() error                      { f.once.Do(func() { close(f.done) }); return nil }

type lifetimePeer struct {
	send             bool
	entered, stopped chan struct{}
}

func (*lifetimePeer) ID() string { return "test-direct" }
func (*lifetimePeer) DialPeer(context.Context, transport.Signaler) (transport.FrameConn, error) {
	return nil, errors.New("unused")
}
func (p *lifetimePeer) AcceptPeer(ctx context.Context, _ []byte, answer func([]byte) error) (transport.FrameConn, error) {
	close(p.entered)
	if p.send {
		if err := answer([]byte("answer")); err != nil {
			return nil, err
		}
	}
	<-ctx.Done()
	close(p.stopped)
	return nil, ctx.Err()
}
func TestPeerAnswerSeparatesRequestAndSessionLifetime(t *testing.T) {
	for _, send := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel before answer", true: "cancel after answer"}[send], func(t *testing.T) {
			frame := &lifetimeFrame{done: make(chan struct{})}
			channel, err := wire.NewChannel(frame, make([]byte, 32), false, nil)
			if err != nil {
				t.Fatal(err)
			}
			registry := rpc.NewRegistry()
			rpc.BindStream(registry, "Peer.Read", func(rpc.Request, *struct{}, io.Reader, *struct{}) error { return nil })
			d := &lifetimePeer{send: send, entered: make(chan struct{}), stopped: make(chan struct{})}
			sess := newConnection(t.Context(), "self", "test-direct", "id", channel, 0)
			defer sess.Close()
			sess.client = &Client{config: options{Config: Config{PeerDrivers: []transport.PeerDriver{d}}}}
			sess.client.config.AllowPeer = registry.IsStream
			sess.peerSlots = make(chan struct{}, 8)
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, err := sess.acceptPeer(parent, &driver.PeerOffer{Peer: driver.Peer{ID: "other", Method: "Peer.Read"}, Driver: d.ID(), Offer: []byte("offer")})
				result <- err
			}()
			<-d.entered
			if send {
				if err := <-result; err != nil {
					t.Fatal(err)
				}
			}
			cancel()
			if !send {
				if err := <-result; err == nil {
					t.Fatal("cancelled request succeeded")
				}
				select {
				case <-d.stopped:
				case <-time.After(time.Second):
					t.Fatal("setup not cancelled")
				}
			} else {
				select {
				case <-d.stopped:
					t.Fatal("request completion stopped setup")
				case <-time.After(30 * time.Millisecond):
				}
				sess.Close()
				select {
				case <-d.stopped:
				case <-time.After(time.Second):
					t.Fatal("session close did not stop setup")
				}
			}
		})
	}
}
