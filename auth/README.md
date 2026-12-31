# Signing in to a Seagull session

The `github.com/v-grabko1999/seagull-rpc/auth` package connects Limen to an RPC session. Limen verifies credentials and second factors and works with storage adapters and OAuth providers. The application chooses the user’s role, supplies storage and code delivery, and decides which RPC methods clients can call.

Each connection has one logical Seagull session. The verified identity is available on the server through `manager.User(r)`. Go and TypeScript clients read the current role with `GetRole()`. A transport upgrade retains the session. A new connection starts a new session with the initial role. The application can implement long-lived sign-in separately.

## Setup

Construct one `*auth.Manager` in the service factory and share it across connections. In this example, `store` is the application’s `limen.DatabaseAdapter`, `secret` is a persistent secret of 32 random bytes, and `lookupRole` looks up an application role by the verified user ID. Import `auth` and `rpc` from `github.com/v-grabko1999/seagull-rpc` and use the standard `context` package.

```go
manager, err := auth.New(auth.Config{
    Store:  store,
    Secret: secret,
    Issuer: "My application",
    Authorize: func(ctx context.Context, u auth.User) (auth.Access, error) {
        role, err := lookupRole(ctx, u.ID)
        return auth.Access{Role: rpc.Role(role)}, err
    },
})
if err != nil {
    return err
}
```

Use an adapter that supports the plugins you enable. For SQLite, initialize your database and apply the schema required by the adapter and the enabled Limen plugins before starting the service. The application owns migrations and database shutdown. Check that the adapter returns the second-factor state as a boolean. Load the secret from private configuration and keep it consistent across restarts. [Manager configuration](auth.go)

Call `WithSession` once from `server.Config.Authorize` when accepting a new connection. If the application already checks a client credential, keep the resulting `permission` policy.

```go
return server.Authorization{
    Context:    manager.WithSession(ctx),
    Permission: permission,
}, nil
```

`server.Config.Authorize` decides whether to accept the connection and can restrict it to specific RPC methods. `auth.Config.Authorize` assigns a verified user’s role and can require a second factor. A rejected user policy, invalid role, or unknown delivery channel stops sign-in. The connection’s method restrictions apply to every role, including administrators. [Connection configuration](../server/server.go) · [Authentication policy tests](auth_test.go)

## RPC handlers

Embed [`rpc.ServerOnly`](../rpc/message.go) in the sign-in service so it runs at the session owner. Each handler takes an `rpc.Request` and delegates to the shared manager. The application can expose registration as its own RPC, handle it internally, or restrict it to administrators.

| Operation | Call | Result |
| --- | --- | --- |
| Registration | `manager.Register(ctx, email, password)` | Returns a `User`. The session keeps its current role |
| Password sign-in | `manager.Password(r, email, password)` | Returns a `Step` and an error. Check the error first |
| Verification | `manager.Verify(r, code)` | Makes the verified identity and role available in the current session |
| Read the data owner | `user, ok := manager.User(r)` | Deny access to personal data if `ok` is false. Otherwise, use `user.ID` |
| Sign-out | `manager.Logout(r)` | Waits for protected operations, cancels incomplete sign-in steps, and ends the session after the response |

At the session owner, use [`r.WithIdentity`](../rpc/identity.go) for writes that depend on the signed-in identity. Check access and finish the storage operation inside the callback using its verified ID and role. Sign-out rejects new protected operations while existing ones finish. A storage operation delegated to another process needs its own permission check.

Call `manager.Logout(r)` from its own RPC and return a response. Go and TypeScript reconnect after a successful reset, with a new session ID, store, and initial role. Handle `client.ErrReconnect` in Go or `SessionResetError` in TypeScript if reconnecting after the acknowledgment fails.

In the password handler, call `manager.Password(r, email, password)` and return its `Step` after checking the error. An empty `step.Next` means sign-in is complete. Otherwise, prompt for a code and pass it to a separate handler that calls `manager.Verify(r, code)` in the same session. The manager checks its policy again before assigning a role. [Password flow](auth.go) · [Verification](factors.go)

Sign-in changes are serialized within a connection. Concurrent input can return `ErrSession` when another operation is in progress. Incomplete steps are discarded when the connection ends.

## Second factors

Implement [`Delivery`](factors.go) to send a code by email, message, or another channel. The driver resolves a verified destination from `recipient.ID`.

```go
type Delivery interface {
    Send(ctx context.Context, recipient auth.User, code string) error
}
```

Pass `Channels: map[string]auth.Delivery{"mail": mailDriver}` to `auth.New`. For an account that requires this factor, return `auth.Access{Role: "reader", Channel: "mail"}`. Delivery failure ends the attempt with `ErrDelivery`. The `totp` channel name is reserved for authenticator apps.

For TOTP enrollment, sign in with a password, call `BeginTOTP(r, password)`, and show the resulting private `otpauth` URI to the owner as a locally generated QR code. Call `ConfirmTOTP(r, code)` in the same session. Active TOTP takes precedence over code delivery. Keep the URI out of logs and third-party QR services.

Sign-in verification and TOTP enrollment allow up to five minutes and five checks. Individual TOTP codes can rotate sooner. Set a separate rate limit for new password attempts. Implement account recovery and lost-factor handling in the application.

## OAuth

Set `BaseURL` to your public callback base URL and pass implementations of `github.com/thecodearcher/limen/plugins/oauth.Provider` in `Providers`. For a generic provider, configure its authorization, token, and profile endpoints and map its stable subject identifier into the account profile. [OAuth session flow](oauth.go)

1. Call `manager.BeginOAuth(r, providerName)` and open the returned URL in the system browser. Keep the original RPC session.
2. Register the exact `redirect_uri` with the provider. The application serves the callback page. Validate its response origin and return `code` and `state` to the original client.
3. Call `manager.FinishOAuth(r, code, state)` from the original session. Limen performs the exchange with PKCE. Restart the sign-in flow after a failure. On success, handle `Step` the same way as for a password.

Seagull uses the plugin API. It initializes Limen’s OAuth support, while the application serves the HTTP callback route. Decide which provider claims to trust and associate permissions with a stable subject identifier. RFC 9700 provides OAuth deployment guidance.

## Tests

From the `seagull-rpc` repository root, run the package tests and the session integration tests.

```sh
go test -race -count=1 ./auth
go test -race -count=1 ./server -run '^TestSessionReset$'
go test -race -count=1 ./rpc -run '^(TestLogoutWaitsForBatchReply|TestLogoutWaitsForStreamReply|TestIdentityChangeCancelledDuringWrite)$'
```

The [auth tests](auth_test.go) cover configuration, verification limits, state isolation, and role policy. The [server integration test](../server/session_reset_test.go) covers session reset and reconnection. The [RPC identity tests](../rpc/identity_test.go) cover identity changes during protected operations. In the consuming application, test registration and sign-in with your real adapter, verification and TOTP enrollment, and the OAuth callback and code exchange with your provider configuration.
