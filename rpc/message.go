package rpc

import (
	"context"
	"errors"
	"fmt"
	"net/rpc"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

// Message is the envelope for a method call, result, or channel control.
// Fields marked as local metadata are available only within the sending process.
//
// Examples:
//
//	{"id":"1","fn":"Arith.Add","args":{"A":1,"B":1}}
//	{"id":"1","result":{"C":2}}
//
// or
//
//	{"id":"1","error":{"msg":"integer overflow"}}
type Message struct {
	// Broadcast is local metadata for the ordered event writer only.
	Broadcast *broadcast.Body `json:"-" msgpack:"-"`
	// Timing is local to the channel. The frame carries no timing data.
	Timing   *observe.Frame `json:"-" msgpack:"-"`
	admitted *admission
	stream   *Stream
	encoded  chan struct{}
	// ReleaseNotification releases the channel after a request without a reply. Only
	// the local session codec sets it.
	ReleaseNotification func() `json:"-" msgpack:"-"`
	// ChannelID binds a response to its local transport and stays off the wire.
	ChannelID string `json:"-"`
	// Context bounds the local writer's wait and stays off the wire.
	Context context.Context `json:"-"`
	// ID associates a response with its request. Zero identifies a message
	// that does not expect a correlated response.
	ID uint64 `json:"id,string,omitempty"`

	// Name of the function to call. If set, this is a request; if
	// unset, this is a response.
	Func string `json:"fn,omitempty"`

	// Optional W3C trace context for the request.
	TraceParent string `json:"traceparent,omitempty"`
	TraceState  string `json:"tracestate,omitempty"`

	// BudgetUS is the caller's remaining time in microseconds. Zero omits the
	// budget. A value of -1 requests cancellation support without a caller deadline.
	BudgetUS int64 `json:"budget_us,omitempty"`
	// StreamID identifies a stream for cancellation across the session.
	// Zero omits this identifier. Stream messages still use lane-local ID values.
	StreamID uint64 `json:"stream_id,string,omitempty"`

	// Reset is set only on the response to a server-side session reset.
	Reset bool `json:"reset,omitempty"`

	// Arguments for the RPC call. Only valid for a request.
	Args interface{} `json:"args,omitempty"`

	// Result of the function call. A response will always have
	// either Result or Error set. Only valid for a response.
	Result interface{} `json:"result,omitempty"`

	// Information on how the call failed. Only valid for a
	// response. Must be present if Result is omitted.
	Error *Error `json:"error,omitempty"`

	// replySink receives the local response of a nested batch call. The callback is
	// never serialized and leaves the wire envelope unchanged.
	replySink func(*Message) error
}

// IsNotification distinguishes a one-way application call from channel control.
func (m *Message) IsNotification() bool {
	return m.ID == 0 && m.Func != "" && !isControlFunction(m.Func)
}

// FinishEncoding releases the caller's arguments when an ordered session
// writer has copied them and still owns its write slot. The writer can then
// finish a committed frame independently of the request deadline.
func (m *Message) FinishEncoding() {
	if m.encoded != nil {
		close(m.encoded)
		m.encoded = nil
	}
}

// Error is the on-wire description of an error that occurred while
// serving the method call.
type Error struct {
	// ErrorID correlates a remote failure with its original log record.
	ErrorID string `json:"error_id,omitempty" msgpack:"ErrorID,omitempty"`
	Field   string `json:"field,omitempty" msgpack:"Field,omitempty"`
	Code    int    `json:"code,omitempty"`
	Msg     string `json:"msg,omitempty"`
}

// Error returns the human-readable message. Check [Error.Code] to distinguish
// failures by kind.
func (e *Error) Error() string {
	return e.Msg
}

// GoString returns a diagnostic Go representation that omits Code.
func (e Error) GoString() string {
	return fmt.Sprintf("%T{Msg: %q}", e, e.Msg)
}

// Public marks an RPC request that does not require a role.
// Connection permissions still apply. The generator checks the marker.
type Public struct{}

// Protected marks an RPC request with an access rule. Server requests can
// declare permitted roles with a roles tag on the embedded marker. Without
// that tag, the generator requires an access check on the receiving side.
type Protected struct{}

// NewNode declares a build-time profile to rpcgen. Put the declaration in
// the service package, for example
//
//	type AV struct{}
//	var _ = rpc.NewNode[AV]("chat-video")
//
// Every RPC service that directly embeds AV by value belongs to this node.
// The name must be a string constant. There is no runtime registry.
func NewNode[Marker ~struct{}](name string) Marker { return Marker{} }

// ServerOnly marks a concrete component that must stay on the server.
// rpcgen reads direct embeddings via go/types. It never inspects values at runtime.
type ServerOnly struct{}

const (
	// InvalidArgument reports invalid request data.
	InvalidArgument = 400
	// Unauthenticated reports that the call requires authentication.
	Unauthenticated = 401
	// PermissionDenied reports that the caller is not allowed to make the call.
	PermissionDenied = 403
	// DeadlineExceeded is the wire code for [context.DeadlineExceeded].
	DeadlineExceeded = 408
	// Canceled is the wire code for [context.Canceled].
	Canceled = 499
)

// IsAccessDenied lets generated contracts preserve validation precedence on
// access denials without replacing an infrastructure or cancellation error.
func IsAccessDenied(err error) bool {
	var e *Error
	return errors.As(err, &e) && (e.Code == Unauthenticated || e.Code == PermissionDenied)
}

// Is preserves cancellation semantics when a cooperative handler finishes
// before the caller observes its own timer. Never infer a timeout from text.
func (e *Error) Is(target error) bool {
	return e.Code == DeadlineExceeded && target == context.DeadlineExceeded ||
		e.Code == Canceled && target == context.Canceled
}

// Invalid returns an [Error] with code [InvalidArgument] and the given field
// and message.
func Invalid(field, message string) error {
	return &Error{Code: InvalidArgument, Field: field, Msg: message}
}

func wireError(err error) *Error {
	var local *reportedError
	var structured *Error
	var id string
	if errors.As(err, &local) {
		id = local.id
	} else if errors.As(err, &structured) {
		copy := *structured
		return &copy
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return &Error{Code: DeadlineExceeded, Msg: context.DeadlineExceeded.Error(), ErrorID: id}
	case errors.Is(err, context.Canceled):
		return &Error{Code: Canceled, Msg: context.Canceled.Error(), ErrorID: id}
	case local != nil:
		return &Error{ErrorID: id, Msg: "RPC transmission failed"}
	default:
		return &Error{Msg: err.Error()}
	}
}

func (e *Error) remote() error {
	if !validErrorID(e.ErrorID) {
		e.ErrorID = ""
	}
	if e.Code == 0 && e.Field == "" && e.ErrorID == "" {
		return rpc.ServerError(e.Msg)
	}
	return e
}

// As preserves the standard net/rpc server error category for untyped remote errors.
func (e *Error) As(target any) bool {
	if v, ok := target.(*rpc.ServerError); ok && e.Code == 0 && e.Field == "" {
		*v = rpc.ServerError(e.Msg)
		return true
	}
	return false
}
