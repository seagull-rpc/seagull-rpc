# Seagull architecture review

This review covers the Go framework, the TypeScript SDK and the example chat. It records package boundaries and the tests that enforce them. See the [architecture](architecture.md), [worker and migration guide](distribution.md), [CLI](../cmd/seagull/README.md) and [paired measurements](benchmarks-transports/2026-12-31/modular/README.md) for the working details.

## Findings and changes

| Area | Problem found | Current contract and regression coverage |
| --- | --- | --- |
| RPC and networking | Dialing, path selection, encoding and RPC dispatch shared implementation details. | [RPC](../rpc/) dispatches typed calls over a [channel](../channel/channel.go). The [standard channel](../channel/seagull/) owns paths, upgrades, independent streams, protection and fallback. An [in-memory implementation](../channel/independent_test.go) exercises the interface. |
| Message format | Giving a serializer a full RPC message exposed the request context and callback state to codecs. | [Envelope](../serialization/serialization.go) carries only wire fields. The [MessagePack](../serialization/messagepack/) and [JSON](../serialization/jsoncodec/) implementations preserve typed batch values. Protocol fixtures and [packet tests](../internal/packet/) exercise encoding and decoding. |
| Broadcast | An identical event could be encoded for every recipient. A test reused the same cached item for different data and verified only the count. | [Items](../internal/broadcast/body.go) are immutable. Encoding is shared within one event or ordered batch and keyed by format, codec and dictionary hash. Tests verify decoded values, isolation and concurrency. Protection still uses the recipient's session keys. |
| Shutdown | Passive watchers added goroutines per connection. A caller of [NewEndpointWithContext](../rpc/endpoint.go) could cancel its context while Serve remained blocked in a read. | Session owners use cancellation callbacks. Serve observes its lifetime, closes the codec and waits for admitted handlers. [Tests](../rpc/endpoint_transport_test.go) cover a reader blocked on a codec without its own context. |
| Browser callbacks | A route change could misdirect a late response. An aborted stream handler could still wait indefinitely for I/O. | [ChannelDelivery](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/src/channel/index.ts) carries the route's signal and reply function. [Browser runtime tests](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/test/logical-channel.test.ts) cover duplicate IDs across routes, stalled reads and writes, cancellation after FIN and a stream sharing a numeric ID with a unary call. |
| Identity | A user could change between admission and a protected write. A timed-out logout could leave stale client state. | [WithIdentity and Reset](../rpc/identity.go) coordinate admission, completion and session replacement. The examples clear the old view on uncertain logout. Chat persists a login ticket only after loading the initial view. [Desktop tests](https://github.com/v-grabko1999/seagull_example/blob/main/clients/apps/wails/bridge_test.go) simulate a failed read. |
| Service construction | Guessing constructors and database dependencies coupled generated code to an application's storage. | [Factory methods](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) build services. [Dependency tests](../internal/architecture/) guard the framework and CLI against database dependencies. The chat owns migrations, transactions, deduplication and its choice of SQLite. |
| Desktop boundary | Generated network clients and workflow decisions were visible to the WebView. | Wails generates its own bindings. The [desktop chat](https://github.com/v-grabko1999/seagull_example/tree/main/clients/apps/wails) owns the connection and screen state in Go. The browser uses its generated TypeScript API. |
| Deployment | A program launched from `bin/` could use a different identity or data directory. A build from the module cache could retain a developer's checkout path. | [Application data](../appdata/) uses the deployed layout. [CLI source resolution](../cmd/seagull/sources.go) distinguishes a versioned install from a local checkout. A [package test](https://github.com/v-grabko1999/seagull-rpc-ts/blob/main/test/package-sdk.mjs) installs the actual SDK archive in a clean directory, checks its integrity and builds a browser client. |
| Diagnostics | Duplicate counters and independent log stores disagreed about the same request. | [Telemetry](../telemetry/) carries the trace through a gateway, worker and callback. The [runtime](../dev/) offers local history and an optional loopback listener, or OTLP export. Sessions still expose current channel state. |

## Inspecting registered methods

[Registry.MethodNames](../rpc/registry.go) returns a sorted snapshot of the registered names. The caller can change the slice without changing the registry. This replaces the prototype's `GetFunctionsName` method. For a runnable example of a complete call, see the [loopback server and client](../server/example_test.go).

## From application code to a worker

For example, the chat factory supplies a message module, an authorization helper, a user module and two named instruments. The implementation in [factory.go](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/factory.go) includes this method.

```go
func (f *Factory) Chat(ctx context.Context, telemetry rpcframework.Telemetry, logger rpcframework.Logger) (*Chat, error) {
    if err := f.open(ctx); err != nil {
        return nil, err
    }
    return NewChat(f.messages(), NewAuth(f.users), f.users, telemetry, logger), nil
}
```

The server opens and migrates the database. Nodes open the same store without running migrations. `f.messages()` creates a local `room.Room`. The [profile declarations](https://github.com/v-grabko1999/seagull_example/blob/main/internal/service/nodes.go) put Chat on the `chat` and `chat-video` profiles. A call delegated to a worker still uses local Go calls for these dependencies. A generated server callback adapter is an explicit network hop, which the generator reports as `SG001`.

A project with no worker declarations runs as a single server. A service with no storage can return its implementation directly. The [generator examples](../rpcgen/README.md) and [scaffold checks](https://github.com/v-grabko1999/seagull_example/tree/main/test/scaffold) show how a factory can own more than one store.

## Reproducing the checks

Check out `seagull-rpc`, `seagull-rpc-ts` and `seagull_example` as sibling directories. In a fresh test checkout run the following from the parent directory. Use disposable application data. Keep existing deployment identities in place when upgrading.

```sh
export GOWORK=off
make -C seagull-rpc verify
make -C seagull-rpc-ts verify
(cd seagull_example && go tool seagull key init && make verify)
```

The browser checks use Chrome. Desktop builds require Wails 3 and its system libraries. See the [chat test guide](https://github.com/v-grabko1999/seagull_example/blob/main/test/README.md) for longer stress runs, routing tests and storage checks. The [previous review](refactoring.md) describes historical test inputs and limitations.

## Desktop verification

On December 31, 2026 the [Linux chat client](wails-locality.png) ran in Xvfb with a fresh SQLite database and one `chat-video` worker. Both the worker and the desktop client started on WebSocket and switched to QUIC. A user registered, sent a message, saved it and played *Coastline*. After the worker was killed, the same window sent another message through the server, reopened the saved message and signed out. SQLite contained two messages, one bookmark, no active grants and no logins. The integrity check returned `ok`.

A separate generated application exercised 34 planned key rotations. Its original Wails build connected over QUIC and the original browser build connected over WebRTC. After an emergency reset, both builds rejected the new server. Rebuilt clients connected with the new key. These checks used disposable identities and ports on the loopback interface.

## Limits

- Single-host throughput does not predict WAN delivery or the capacity of a small VPS. The [virtual machine study](https://github.com/v-grabko1999/seagull_example/blob/main/test/vpslab/results/2026-12-30/README.md) uses a different workload.
- A canceled RPC can already have committed. Use a durable operation identifier for retryable writes. A reset terminates a logical session and a reconnect can fail.
- The server key identifies the peer. A planned rotation proves continuity to clients. An emergency reset requires rebuilt clients and workers. A public pin alone cannot attest to a client binary. Keep the separate desktop credential and worker credentials private.
- Local checks use temporary data and a local module source for unpublished versions. External release assets and GitHub-hosted CI require the corresponding repositories and tags. The ordinary interoperability tests do not constitute a cryptographic audit.
