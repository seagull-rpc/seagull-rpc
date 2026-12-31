package session

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

var errChannelClosed = errors.New("RPC channel closed")
var errDrainTimeout = errors.New("timed out waiting for RPCs on the previous channel")

type sessionChannel struct {
	ctx            context.Context
	cancel         context.CancelFunc
	id             string
	profile        string
	codec          rpc.Codec
	outbound       map[uint64]bool // true after the caller sent cancellation
	abandoned      int
	inbound        map[uint64]struct{}
	draining       bool
	peerDrainEpoch uint64
	localDrained   bool
	holds          int
	closed         bool
	timer          *time.Timer
	drainEpoch     uint64
}

type channelMessage struct {
	channel *sessionChannel
	msg     rpc.Message
}

type sessionCodec struct {
	rpc.ValueDecoder
	parent       context.Context
	mu           sync.Mutex
	channels     map[string]*sessionChannel
	active       string
	switchEpoch  uint64
	drainTimeout time.Duration
	inbound      chan channelMessage
	done         chan struct{}
	changed      chan struct{}
	closeOnce    sync.Once
	failPending  func([]uint64, error)
	onDrain      func(string, uint64)
	onLoss       func(string)
	onSelection  func()
}

func newSessionCodec(id string, codec rpc.Codec, timeout time.Duration, profile ...string) *sessionCodec {
	return sessionCodecFor(context.Background(), id, codec, timeout, profile...)
}
func sessionCodecFor(parent context.Context, id string, codec rpc.Codec, timeout time.Duration, profile ...string) *sessionCodec {
	if timeout <= 0 {
		timeout = time.Minute
	}
	// All channels in a session use the same serializer. Keep only the
	// decoder so a drained bootstrap channel can be collected.
	var decoder rpc.ValueDecoder = codec
	if c, ok := codec.(interface{ ValueDecoder() rpc.ValueDecoder }); ok {
		decoder = c.ValueDecoder()
	}
	session := &sessionCodec{
		ValueDecoder: decoder,
		parent:       parent,
		channels:     make(map[string]*sessionChannel),
		active:       id,
		drainTimeout: timeout,
		inbound:      make(chan channelMessage),
		done:         make(chan struct{}),
		changed:      make(chan struct{}),
	}
	_ = session.add(id, codec, profile...)
	return session
}

func (s *sessionCodec) add(id string, codec rpc.Codec, profile ...string) error {
	s.mu.Lock()
	select {
	case <-s.done:
		s.mu.Unlock()
		return errChannelClosed
	default:
	}
	if _, exists := s.channels[id]; exists {
		s.mu.Unlock()
		return errors.New("channel ID already exists")
	}
	ctx, cancel := context.WithCancel(s.parent)
	channel := &sessionChannel{
		id: id, codec: codec, ctx: ctx, cancel: cancel,
		outbound: make(map[uint64]bool),
		inbound:  make(map[uint64]struct{}),
	}
	if len(profile) > 0 {
		channel.profile = profile[0]
	}
	s.channels[id] = channel
	observeCodec(ctx, codec, channel.profile)
	s.mu.Unlock()
	go func() {
		for {
			var msg rpc.Message
			if err := codec.ReadMessage(&msg); err != nil {
				s.drop(channel, err)
				return
			}
			msg.ChannelID = id
			msg.Context = channel.ctx
			select {
			case s.inbound <- channelMessage{channel, msg}:
			case <-s.done:
				return
			}
		}
	}()
	return nil
}

func (s *sessionCodec) ReadMessage(msg *rpc.Message) error {
	for {
		select {
		case <-s.done:
			return errChannelClosed
		case packet := <-s.inbound:
			s.mu.Lock()
			channel := packet.channel
			if channel.closed {
				s.mu.Unlock()
				continue
			}
			switch {
			case packet.msg.Func == "":
				cancelled, bound := channel.outbound[packet.msg.ID]
				if !bound {
					s.mu.Unlock()
					s.drop(channel, errors.New("RPC response arrived on the wrong channel"))
					continue
				}
				if cancelled {
					channel.abandoned--
				}
				delete(channel.outbound, packet.msg.ID)
			case packet.msg.ID != 0:
				channel.inbound[packet.msg.ID] = struct{}{}
			case packet.msg.IsNotification():
				// No reply will release an ID. Keep this channel alive until each
				// handler finishes.
				packet.msg.ReleaseNotification = s.holdLocked(channel)
			}
			s.mu.Unlock()
			*msg = packet.msg
			s.checkDrain(channel)
			return nil
		}
	}
}

func (s *sessionCodec) WriteMessage(msg *rpc.Message) error {
	s.mu.Lock()
	id := s.active
	if msg.Func == "" && msg.ChannelID != "" {
		id = msg.ChannelID
	}
	channel := s.channels[id]
	if channel == nil || channel.closed {
		s.mu.Unlock()
		return errChannelClosed
	}
	notification := msg.IsNotification()
	if notification {
		channel.holds++
	} else if msg.Func != "" && msg.ID != 0 {
		channel.outbound[msg.ID] = false
	}
	s.mu.Unlock()
	err := channel.codec.WriteMessage(msg)
	var notSent interface{ NotSent() bool }
	localError := errors.As(err, &notSent) && notSent.NotSent()
	if localError && msg.Func == "" && msg.ID != 0 {
		// Report a failed reply to the caller and return the original error for
		// logging. If the error reply also fails, close the channel so the peer can
		// finish its pending calls.
		response := &rpc.Message{ID: msg.ID, Reset: msg.Reset, Error: &rpc.Error{Msg: "could not encode RPC response"}, Context: msg.Context}
		if responseErr := channel.codec.WriteMessage(response); responseErr != nil {
			err, localError = responseErr, false
		}
	}
	s.mu.Lock()
	if notification {
		channel.holds--
	} else if localError && msg.Func != "" && msg.ID != 0 {
		delete(channel.outbound, msg.ID)
	}
	if msg.Func == "" {
		delete(channel.inbound, msg.ID)
	}
	s.mu.Unlock()
	if err != nil && !localError {
		s.drop(channel, err)
	} else {
		s.checkDrain(channel)
	}
	return err
}

func (s *sessionCodec) writeControl(id string, msg *rpc.Message) error {
	s.mu.Lock()
	channel := s.channels[id]
	s.mu.Unlock()
	if channel == nil {
		return errChannelClosed
	}
	return channel.codec.WriteMessage(msg)
}

// A peer that never responds, even to cancelled calls, must not retain
// unbounded correlation state. Only the affected carrier is retired.
const maxUnansweredCancellations = 1024

// CancelCall follows the original request across channel migration. A
// completed, unsent or dropped request no longer has an outbound entry.
// Streams have a separate session-wide ID and an independent data lane.
func (s *sessionCodec) CancelCall(target rpc.Cancellation) {
	s.mu.Lock()
	var selected *sessionChannel
	if target.Stream {
		selected = s.channels[s.active]
	} else {
		for _, ch := range s.channels {
			if cancelled, ok := ch.outbound[target.ID]; ok && !cancelled {
				if ch.abandoned >= maxUnansweredCancellations {
					s.mu.Unlock()
					s.drop(ch, errors.New("too many unanswered cancellations"))
					return
				}
				ch.outbound[target.ID] = true
				ch.abandoned++
				selected = ch
				break
			}
		}
	}
	s.mu.Unlock()
	if selected == nil {
		return
	}
	if err := selected.codec.WriteMessage(&rpc.Message{Func: rpc.CancelFunction, Args: target}); err != nil {
		s.drop(selected, err)
	}
}

func (s *sessionCodec) switchTo(id string, epochs ...uint64) error {
	s.mu.Lock()
	next := s.channels[id]
	if next == nil || next.closed {
		s.mu.Unlock()
		return errChannelClosed
	}
	if s.active == id {
		s.mu.Unlock()
		return nil
	}
	epoch := s.switchEpoch + 1
	if len(epochs) != 0 {
		epoch = epochs[0]
	}
	if epoch <= s.switchEpoch {
		s.mu.Unlock()
		return errors.New("stale channel switch generation")
	}
	s.switchEpoch = epoch
	old := s.channels[s.active]
	s.active = id
	close(s.changed)
	s.changed = make(chan struct{})
	next.draining, next.localDrained = false, false
	next.peerDrainEpoch = 0
	next.drainEpoch = epoch
	if next.timer != nil {
		next.timer.Stop()
	}
	if old != nil && !old.closed {
		old.draining = true
		old.drainEpoch = epoch
		old.timer = time.AfterFunc(s.drainTimeout, func() { s.expireDrain(old, epoch) })
	}
	selection := s.onSelection
	s.mu.Unlock()
	if selection != nil {
		selection()
	}
	if old != nil {
		s.checkDrain(old)
	}
	return nil
}

func (s *sessionCodec) peerDrain(id string, epoch uint64) {
	s.mu.Lock()
	channel := s.channels[id]
	// An ACK can precede activation of the other channel. Remember the generation and
	// wait for the corresponding local switch before closing this channel.
	if channel != nil && epoch != 0 && epoch >= channel.drainEpoch && epoch > channel.peerDrainEpoch {
		channel.peerDrainEpoch = epoch
	}
	s.mu.Unlock()
	if channel != nil {
		s.checkDrain(channel)
	}
}

func (s *sessionCodec) hold(id string) (func(), error) {
	s.mu.Lock()
	channel := s.channels[id]
	if channel == nil || channel.closed {
		s.mu.Unlock()
		return nil, errChannelClosed
	}
	release := s.holdLocked(channel)
	s.mu.Unlock()
	return release, nil
}

func (s *sessionCodec) holdLocked(channel *sessionChannel) func() {
	channel.holds++
	return sync.OnceFunc(func() {
		s.mu.Lock()
		channel.holds--
		s.mu.Unlock()
		s.checkDrain(channel)
	})
}

func (channel *sessionChannel) readyToDrain() bool {
	return channel.draining && !channel.closed && len(channel.outbound) == 0 && len(channel.inbound) == 0 && channel.holds == 0
}

func (s *sessionCodec) checkDrain(channel *sessionChannel) {
	s.mu.Lock()
	if !channel.readyToDrain() {
		s.mu.Unlock()
		return
	}
	epoch := channel.drainEpoch
	if !channel.localDrained {
		channel.localDrained = true
		if handler := s.onDrain; handler != nil {
			// The peer may have acknowledged before the switch. Wait for our own
			// acknowledgment to finish writing before closing.
			release := s.holdLocked(channel)
			s.mu.Unlock()
			go func() {
				defer release()
				handler(channel.id, epoch)
			}()
			return
		}
	}
	closeNow := channel.peerDrainEpoch == epoch
	s.mu.Unlock()
	if closeNow {
		s.drop(channel, errChannelClosed, epoch)
	}
}

func (s *sessionCodec) expireDrain(channel *sessionChannel, epoch uint64) {
	s.drop(channel, errDrainTimeout, epoch)
}

func (s *sessionCodec) drop(channel *sessionChannel, reason error, epoch ...uint64) {
	s.mu.Lock()
	if len(epoch) != 0 && reason == errChannelClosed && !channel.readyToDrain() {
		// Another request may have arrived between checkDrain and drop.
		s.mu.Unlock()
		return
	}
	if channel.closed || (len(epoch) != 0 && (!channel.draining || channel.drainEpoch != epoch[0])) {
		s.mu.Unlock()
		return
	}
	channel.closed = true
	delete(s.channels, channel.id)
	close(s.changed)
	s.changed = make(chan struct{})
	if channel.timer != nil {
		channel.timer.Stop()
	}
	ids := make([]uint64, 0, len(channel.outbound))
	for id := range channel.outbound {
		ids = append(ids, id)
	}
	fail, loss := s.failPending, s.onLoss
	remaining := false
	for _, candidate := range s.channels {
		remaining = remaining || !candidate.closed
	}
	s.mu.Unlock()
	channel.cancel()
	_ = channel.codec.Close()
	if len(ids) != 0 && fail != nil {
		fail(ids, reason)
	}
	if loss != nil {
		go loss(channel.id)
	}
	if !remaining {
		_ = s.Close()
	}
}

func (s *sessionCodec) FatalWriteError(error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, channel := range s.channels {
		if !channel.closed {
			return false
		}
	}
	return true
}

// CompressionStats reads the active channel's settings, including after migration or
// fallback.
func (s *sessionCodec) CompressionStats() rpc.CompressionStat {
	s.mu.Lock()
	channel := s.channels[s.active]
	var provider rpc.CompressionStatsProvider
	if channel != nil {
		provider, _ = channel.codec.(rpc.CompressionStatsProvider)
	}
	s.mu.Unlock()
	if provider != nil {
		return provider.CompressionStats()
	}
	return rpc.CompressionStat{}
}

func (s *sessionCodec) Close() error {
	s.closeOnce.Do(func() {
		close(s.done)
		s.mu.Lock()
		channels := make([]*sessionChannel, 0, len(s.channels))
		for _, channel := range s.channels {
			channel.closed = true
			if channel.timer != nil {
				channel.timer.Stop()
			}
			channels = append(channels, channel)
		}
		s.mu.Unlock()
		for _, channel := range channels {
			channel.cancel()
			_ = channel.codec.Close()
		}
	})
	return nil
}

// A separate stream can outlive its selection as the active session path.
// Pin its profile once when the codec is attached.
func observeCodec(ctx context.Context, codec rpc.Codec, profile string) {
	if ch, ok := codec.(interface{ Observe(*observe.Scope, string) }); ok {
		ch.Observe(observe.From(ctx), profile)
	}
}
