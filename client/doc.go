// Package client makes RPC calls, serves callbacks, and transfers streams
// through a logical channel.
//
// Use [New] to bind a [Client] to a dialer. Register callback handlers in
// [Config] before calling [Client.Start]. The caller owns the client and
// should call [Client.Close] when finished.
//
// Use [Client.Session] to work with one authenticated session. A route
// change preserves it. A server-initiated reset replaces it. Callers that
// keep a reference to a session can watch [Session.Done] to discard
// session-specific state.
package client
