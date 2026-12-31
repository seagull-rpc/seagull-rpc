package rpc

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

// Controls grants the session implementation access to the protocol dispatcher.
// Applications use ordinary RPC methods. Channel drivers receive channel.Controls.
func (e *Endpoint) Controls(_ drivercontrol.Key) controls {
	return controls{endpoint: e}
}

type controls struct{ endpoint *Endpoint }

// OnShutdown runs f once, asynchronously, when either the owner or the
// endpoint stops. An idle session does not need a goroutine for each signal.
func (c controls) OnShutdown(owner context.Context, f func()) {
	stop := context.AfterFunc(owner, f)
	context.AfterFunc(c.endpoint.lifetime, func() {
		if stop() {
			f()
		}
	})
}

var errReservedControl = errors.New("rpc: reserved control method")

// Call sends a correlated control request and waits for its reply.
func (c controls) Call(ctx context.Context, method string, request, reply any) error {
	return c.endpoint.callContext(ctx, method, request, reply, true, nil)
}

// SetHandler installs an ordinary control handler or removes it if handler
// is nil. The control name must belong to the protocol's control namespace.
func (c controls) SetHandler(function string, handler func(*Message)) error {
	if strings.HasPrefix(function, drivercontrol.Prefix) {
		return errReservedControl
	}
	return c.endpoint.setControlHandler(function, handler)
}

// SetCorrelatedHandler installs a cancellable internal request handler. The
// wrapper owns the goroutine and tracks cancellation before the reader advances.
func (c controls) SetCorrelatedHandler(function string, handler func(*Message)) error {
	if strings.HasPrefix(function, drivercontrol.Prefix) {
		return errReservedControl
	}
	if handler == nil {
		return c.endpoint.setControlHandler(function, nil)
	}
	return c.endpoint.setControlHandler(function, c.endpoint.correlatedHandler(handler))
}

// SetDriverHandler installs or replaces a correlated handler in the driver's
// private control namespace. A nil handler removes the registration.
func (c controls) SetDriverHandler(function string, handler func(*Message)) error {
	return c.endpoint.setDriverHandler(function, handler, false)
}

// RegisterDriverHandler installs a private control without replacing another handler.
func (c controls) RegisterDriverHandler(function string, handler func(*Message)) error {
	if handler == nil {
		return errors.New("rpc: nil driver handler")
	}
	return c.endpoint.setDriverHandler(function, handler, true)
}

func (e *Endpoint) setDriverHandler(function string, handler func(*Message), once bool) error {
	if !strings.HasPrefix(function, drivercontrol.Prefix) {
		return errReservedControl
	}
	if handler == nil {
		return e.setControlHandler(function, nil)
	}
	wrapped := e.correlatedHandler(handler)
	if !once {
		return e.setControlHandler(function, wrapped)
	}
	e.controlMu.Lock()
	defer e.controlMu.Unlock()
	if _, exists := e.controlHandlers[function]; exists {
		return errors.New("rpc: driver handler already registered")
	}
	e.controlHandlers[function] = wrapped
	return nil
}

func (e *Endpoint) correlatedHandler(handler func(*Message)) func(*Message) {
	return func(msg *Message) {
		if msg.ID == 0 {
			return
		}
		parent := e.lifetime
		if msg.ChannelID != "" && msg.Context != nil {
			parent = msg.Context
		}
		ctx, cancel := incomingContext(parent, msg.BudgetUS, true)
		id := inboundID{channel: msg.ChannelID, id: msg.ID}
		if msg.BudgetUS != 0 {
			if err := e.track(id, cancel); err != nil {
				cancel()
				e.shutdown(err)
				return
			}
		}
		msg.Context = ctx
		e.server.running.Add(1)
		go func() {
			defer e.server.running.Done()
			defer cancel()
			if msg.BudgetUS != 0 {
				defer e.untrack(id)
			}
			handler(msg)
		}()
	}
}

func (e *Endpoint) setControlHandler(function string, handler func(*Message)) error {
	if !isControlFunction(function) {
		return fmt.Errorf("rpc: control function %q must use %q prefix", function, controlFunctionPrefix)
	}
	e.controlMu.Lock()
	defer e.controlMu.Unlock()
	if handler == nil {
		delete(e.controlHandlers, function)
		return nil
	}
	e.controlHandlers[function] = handler
	return nil
}

// Send is for untagged protocol messages such as a route selection.
func (c controls) Send(function string, args any) error {
	e := c.endpoint
	if strings.HasPrefix(function, drivercontrol.Prefix) {
		return errReservedControl
	}
	if !isControlFunction(function) {
		return fmt.Errorf("rpc: control function %q must use %q prefix", function, controlFunctionPrefix)
	}
	if err := e.codec.WriteMessage(&Message{Func: function, Args: args}); err != nil {
		if e.fatalWriteError(err) {
			e.shutdown(fmt.Errorf("seagull primary control write: %w", err))
		}
		return err
	}
	return nil
}

// Reply writes the correlated result back to the path that carried the request.
func (c controls) Reply(request *Message, result any, callErr error) error {
	if request == nil || request.ID == 0 || !isControlFunction(request.Func) {
		return errors.New("rpc: invalid correlated control request")
	}
	reply := &Message{ID: request.ID, ChannelID: request.ChannelID}
	if callErr != nil {
		reply.Error = wireError(callErr)
	} else {
		reply.Result = result
	}
	return c.endpoint.send(reply)
}

func (e *Endpoint) sendControlError(id uint64, channelID, message string) error {
	if err := e.codec.WriteMessage(&Message{ID: id, ChannelID: channelID, Error: &Error{Msg: message}}); err != nil {
		if e.fatalWriteError(err) {
			e.shutdown(fmt.Errorf("seagull primary control error write: %w", err))
		}
		return err
	}
	return nil
}
