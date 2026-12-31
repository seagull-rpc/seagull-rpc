// Package ws implements the WebSocket transport for Seagull.
//
// [New] constructs a provider without opening a listener. Mount
// [WSTransport.Handle] on the application's HTTP router. The application
// manages TLS, middleware, and the listener. [WSTransport.StartServer] and
// [WSTransport.StartClient] activate the corresponding role.
package ws
