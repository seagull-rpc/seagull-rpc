// Package seagull provides the instrumentation interfaces that generated
// applications pass to service constructors.
//
// Declare [Telemetry] and [Logger] parameters on the service factory
// method and store them in named fields on the service. Pass the current
// request as the context for operations that belong to its trace. A
// handwritten constructor can use [ServiceTelemetry] and [ServiceLogger]
// with the application context instead.
//
// The [rpc] package dispatches calls. The [client] and [server] packages
// connect the dispatcher to a logical [channel.Conn]. The standard
// [Seagull channel] negotiates a route and handles changes to that route
// for the lifetime of the session.
//
// [rpc]: https://pkg.go.dev/github.com/v-grabko1999/seagull-rpc/rpc
// [client]: https://pkg.go.dev/github.com/v-grabko1999/seagull-rpc/client
// [server]: https://pkg.go.dev/github.com/v-grabko1999/seagull-rpc/server
// [Seagull channel]: https://pkg.go.dev/github.com/v-grabko1999/seagull-rpc/channel/seagull
// [channel.Conn]: https://pkg.go.dev/github.com/v-grabko1999/seagull-rpc/channel#Conn
package seagull
