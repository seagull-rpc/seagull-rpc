package rpc

import "errors"

// BindForward registers an additional entry point for an existing handler. Registration
// fixes the target independently of request data.
func BindForward[Q any](reg *Registry, alias, target string, prepare func(Request, *Q) error) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	next := reg.functions[target]
	if next == nil || prepare == nil || alias == "" || alias == BatchFunction || isControlFunction(alias) || reg.functions[alias] != nil {
		panic("rpc: invalid route " + alias + " → " + target)
	}
	reg.streams[alias] = reg.streams[target]
	reg.functions[alias] = func(r Request, msg *Message) (any, callPhase, error) {
		if !r.Endpoint.Allows(target) {
			return nil, phasePermission, errors.New("forbidden: function is not permitted")
		}
		if r.stream != nil {
			prev := r.stream.allow
			r.stream.allow = func() bool { return prev() && r.Endpoint.Allows(target) }
		}
		q := new(Q)
		if err := r.Endpoint.codec.UnmarshalArgs(msg, q); err != nil {
			return nil, phaseUnmarshal, err
		}
		if _, ok := r.Session.admittedRevision(r.revision); !ok {
			return nil, phasePermission, &Error{Code: 403, Msg: "session identity changed during admission"}
		}
		if err := prepare(r, q); err != nil {
			return nil, phaseInvoke, r.Endpoint.server.registry.mapError(alias, q, err)
		}
		// As with batches, decode only the transmitted fields into a fresh server
		// request. Private client middleware state stays on the client.
		forwarded := *msg
		forwarded.Func = target
		forwarded.Args = nestedValue{*q}
		return next(r, &forwarded)
	}
}
