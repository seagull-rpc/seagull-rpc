// Package rpc provides service registration, request dispatch, access rules, and
// logical session state.
//
// Use [Bind] or [Registry.RegisterService] to register handlers. A handler receives a
// [Request] with the caller's context and session. A connection's [Permission] and the
// registry's role rules both apply before dispatch.
//
// An [Endpoint] handles calls in both directions. Channel drivers manage message
// delivery and streams. A change of transport can preserve the endpoint and
// its session.
package rpc
