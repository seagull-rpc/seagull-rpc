// Package server accepts RPC sessions and manages access to application
// methods, callbacks, and file uploads.
//
// Pass a [github.com/v-grabko1999/seagull-rpc/channel.Listener] to [New].
// Before accepting calls, set the registry and authorization policy on
// [Config] and call [Server.Start]. Each connection receives a [Session].
// A transport upgrade preserves the session, its role, and its store.
//
// Call [Server.Close] at shutdown. The application is responsible for
// stopping any HTTP server it uses to accept connections.
package server
