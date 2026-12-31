package driver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

const attachTimeout = 15 * time.Second

var errLimit = errors.New("stream connection limit reached")

type reservation struct {
	reverse chan rpc.Lane
	done    <-chan struct{}
	timer   *time.Timer
}
type idleLane struct {
	codec rpc.Codec
	timer *time.Timer
}
type pool struct {
	host      Host
	bootstrap func(context.Context) (transport.FrameConn, error)
	idle      time.Duration
	slots     chan struct{}
	mu        sync.Mutex
	free      map[*idleLane]bool
	pending   map[string]*reservation
}

// NewPool manages independent connections for a bootstrap transport.
// Nonpositive n and idle use eight connections and 30 seconds, respectively.
// The bootstrap function is used on the client side only.
func NewPool(h Host, bootstrap func(context.Context) (transport.FrameConn, error), n int, idle time.Duration) Pool {
	if n <= 0 {
		n = 8
	}
	if idle <= 0 {
		idle = 30 * time.Second
	}
	p := &pool{host: h, bootstrap: bootstrap, idle: idle, slots: make(chan struct{}, n), free: make(map[*idleLane]bool), pending: make(map[string]*reservation)}
	if h.Server {
		Bind(h, "reserve", func(ctx context.Context, _ *struct{}) (Proof, error) { return p.reserve(ctx, &reservation{}) })
	} else {
		Bind(h, "open", p.reverse)
		Bind(h, "trim", func(context.Context, *struct{}) (trimResult, error) {
			c := p.takeIdle()
			if c == nil {
				return trimResult{}, nil
			}
			c.Close()
			return trimResult{Freed: true}, nil
		})
	}
	context.AfterFunc(h.Context, func() {
		p.mu.Lock()
		for id, r := range p.pending {
			r.timer.Stop()
			delete(p.pending, id)
			<-p.slots
		}
		for v := range p.free {
			v.timer.Stop()
			delete(p.free, v)
			_ = v.codec.Close()
		}
		p.mu.Unlock()
	})
	return p
}

type trimResult struct{ Freed bool }

func (p *pool) takeIdle() rpc.Codec {
	p.mu.Lock()
	defer p.mu.Unlock()
	for v := range p.free {
		delete(p.free, v)
		v.timer.Stop()
		return v.codec
	}
	return nil
}

func (p *pool) reserve(ctx context.Context, r *reservation) (Proof, error) {
	select {
	case p.slots <- struct{}{}:
	default:
		if r.reverse == nil {
			return Proof{}, errLimit
		}
		// An idle outgoing lane may occupy the last slot. Only its owner can
		// distinguish an idle connection from a live call waiting for data.
		var trimmed trimResult
		if err := p.host.Call(ctx, "trim", struct{}{}, &trimmed); err != nil {
			return Proof{}, err
		}
		if !trimmed.Freed {
			return Proof{}, errLimit
		}
		select {
		case p.slots <- struct{}{}:
		case <-ctx.Done():
			return Proof{}, ctx.Err()
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.host.Context.Err() != nil {
		<-p.slots
		return Proof{}, rpc.ErrEndpointClosed
	}
	var token [32]byte
	rand.Read(token[:])
	id := hex.EncodeToString(token[:])
	p.pending[id] = r
	r.timer = time.AfterFunc(attachTimeout, func() { p.withdraw(id) })
	return Proof{SessionID: p.host.SessionID(), Ticket: id}, nil
}

func (p *pool) take(id string) *reservation {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.pending[id]
	if r != nil {
		delete(p.pending, id)
		r.timer.Stop()
	}
	return r
}
func (p *pool) withdraw(id string) {
	if p.take(id) != nil {
		<-p.slots
	}
}

func (p *pool) Accept(proof Proof, c rpc.Codec) error {
	if !p.host.Server || proof.SessionID != p.host.SessionID() {
		return errors.New("invalid driver session")
	}
	r := p.take(proof.Ticket)
	if r == nil {
		return errors.New("expired driver reservation")
	}
	defer func() { <-p.slots }()
	stop := context.AfterFunc(p.host.Context, func() { c.Close() })
	defer stop()
	if err := c.WriteMessage(&rpc.Message{Func: Attached}); err != nil {
		return err
	}
	if r.reverse == nil {
		p.host.Serve(c)
		return nil
	}
	done := make(chan struct{})
	var once sync.Once
	lane := rpc.Lane{Codec: c, Release: func(bool) { once.Do(func() { close(done) }) }}
	select {
	case r.reverse <- lane:
	case <-r.done:
		return context.Canceled
	case <-p.host.Context.Done():
		return rpc.ErrEndpointClosed
	}
	select {
	case <-done:
	case <-p.host.Context.Done():
	}
	return nil
}

type managedCodec struct {
	rpc.Codec
	stop func() bool
}

func (c *managedCodec) Close() error { c.stop(); return c.Codec.Close() }

func (p *pool) dial(ctx context.Context, proof Proof) (rpc.Codec, error) {
	if proof.SessionID != p.host.SessionID() || len(proof.Ticket) != 64 {
		return nil, errors.New("invalid attach proof")
	}
	conn, err := p.bootstrap(ctx)
	if err != nil {
		return nil, err
	}
	c, err := p.host.Dial(ctx, conn, proof)
	if err != nil {
		conn.Close()
		return nil, err
	}
	stop := context.AfterFunc(p.host.Context, func() { c.Close() })
	return &managedCodec{c, stop}, nil
}

// Only the client dials. A reverse request never supplies a URL.
func (p *pool) reverse(parent context.Context, proof *Proof) (struct{}, error) {
	ctx, cancel := context.WithTimeout(parent, attachTimeout)
	defer cancel()
	select {
	case p.slots <- struct{}{}:
	default:
		return struct{}{}, errLimit
	}
	c, err := p.dial(ctx, *proof)
	if err != nil {
		<-p.slots
		return struct{}{}, err
	}
	go func() { defer func() { <-p.slots }(); defer c.Close(); p.host.Serve(c) }()
	return struct{}{}, nil
}

func (p *pool) Open(parent context.Context) (rpc.Lane, error) {
	ctx, cancel := context.WithTimeout(parent, attachTimeout)
	defer cancel()
	stop := context.AfterFunc(p.host.Context, cancel)
	defer stop()
	if p.host.Server {
		r := &reservation{reverse: make(chan rpc.Lane), done: ctx.Done()}
		proof, err := p.reserve(ctx, r)
		if err != nil {
			return rpc.Lane{}, err
		}
		defer p.withdraw(proof.Ticket)
		if err := p.host.Call(ctx, "open", proof, &struct{}{}); err != nil {
			return rpc.Lane{}, err
		}
		select {
		case lane := <-r.reverse:
			return lane, nil
		case <-ctx.Done():
			return rpc.Lane{}, ctx.Err()
		}
	}
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return rpc.Lane{}, ctx.Err()
	}
	if c := p.takeIdle(); c != nil {
		return p.lease(c), nil
	}
	var proof Proof
	if err := p.host.Call(ctx, "reserve", struct{}{}, &proof); err != nil {
		<-p.slots
		return rpc.Lane{}, err
	}
	c, err := p.dial(ctx, proof)
	if err != nil {
		<-p.slots
		return rpc.Lane{}, err
	}
	return p.lease(c), nil
}

func (p *pool) lease(c rpc.Codec) rpc.Lane {
	var once sync.Once
	return rpc.Lane{Codec: c, Release: func(ok bool) {
		once.Do(func() {
			defer func() { <-p.slots }()
			p.mu.Lock()
			defer p.mu.Unlock()
			if !ok || p.host.Context.Err() != nil {
				c.Close()
				return
			}
			v := &idleLane{codec: c}
			p.free[v] = true
			v.timer = time.AfterFunc(p.idle, func() {
				p.mu.Lock()
				unused := p.free[v]
				delete(p.free, v)
				p.mu.Unlock()
				if unused {
					c.Close()
				}
			})
		})
	}}
}
