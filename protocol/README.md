# Seagull compression and broadcast

Standard Seagull protection uses version 5 encrypted frames. The handshake uses version 5 or [hybrid version 6](../docs/protocol.md#hybrid-version-6-handshake). Both ends negotiate compression inside the encrypted channel. Upgrade the server, workers, Go clients, and browser builds together. The server rejects clients without the `Compression` field during session setup. See the [wire protocol](../docs/protocol.md) for the full specification.

## User authentication and bootstrap

The web server or application publishing the WS upgrader or another public bootstrap endpoint owns user authentication. It sets credential, permission, expiration, and revocation policies through `server.Config.Authorize`. HTTP middleware may gate the WS upgrade. Applications using other bootstrap transports provide an equivalent gate.

The signed Seagull handshake verifies the server identity and establishes a protected channel. The client then submits application credentials in the encrypted bootstrap. The library calls `Config.Authorize` before opening an RPC session. HTTP middleware alone does not set the RPC user.

After losing all channels, `Client.Reconnect` performs a new handshake and bootstrap and verifies credentials again. Valid credentials may restore the user’s access on a new RPC session. The old session and its unfinished uploads are discarded. Go and TypeScript can establish [cryptographic continuity](../docs/protocol.md#34-shared-go-and-typescript-wire-core-and-cryptographic-resumption) with a single-use HMAC ticket. Go keeps the ticket in memory on the current Client. `seagull.ClientConfig.DisableResumption` disables this feature, and `Session.Stats().Resumed` reports the outcome. The server must configure `ResumptionIdentity`. Every new RPC session still requires credentials and an authorization check.

## Compression modes

| Value | Go | Behavior |
| --- | --- | --- |
| `off` | `rpc.CompressionOff` | Send uncompressed MessagePack and reject incoming compressed frames |
| `zstd` | `rpc.CompressionZstd` | Use Zstandard without a dictionary. This is the default for clients |
| `zstd-dict` | `rpc.CompressionDictionary` | Use a trained Zstandard dictionary after it is confirmed for the channel |

With compression enabled, the library tries it when the body exceeds **1,024 bytes** and keeps the compressed representation only if it is smaller. Size checks, encryption, authentication, and replay protection apply in every mode.

### Servers and workers

A scaffolded server reads `seagull/config/app.json`. `compression` controls client sessions, and `node_compression` controls the gateway connection to workers. An absent section or mode means `zstd` for clients and `off` for workers. The two policies are independent.

To use a dictionary only for clients, place `chat.dict` beside the configuration file.

```json
{
  "compression": {
    "mode": "zstd-dict",
    "dictionary": "chat.dict"
  },
  "node_compression": {"mode": "off"}
}
```

For INI, pass `config/app.ini` to `LoadCompression` from `github.com/v-grabko1999/seagull-rpc/channel/seagull`.

```ini
[compression]
mode = zstd

[node_compression]
mode = off
```

Both sections accept all three modes, and each can select a separate dictionary. The generated server loads the settings once and passes each policy to the appropriate channel.

The example aliases `github.com/v-grabko1999/seagull-rpc/channel/seagull` to `channel` and `github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull` to `nodeseagull`. `appdata` is `github.com/v-grabko1999/seagull-rpc/appdata`, and `seagull.Files()` supplies the application's embedded filesystem. `signingKey` is a `rotation.Signer`. The application supplies `storage`, `ctx`, `mux`, and `app`. See the generated `internal/server/server.go` for the complete startup sequence.

```go
compression, err := channel.LoadCompression(seagull.Files(), "config/app.json")
if err != nil {
    return err
}
link := channel.NewServer(channel.ServerConfig{
    KeyID: "local", SignPriv: signingKey.Key, KeyHistory: signingKey.History,
})
bus, err := server.New(storage, link, compression.Clients)
if err != nil {
    return err
}
defer bus.Close()
// Start bus with bus.Start(ctx, server.Config{...}), supplying Registry and Authorize.
mux.Handle("GET /rpc", link.Handle())
dir := appdata.DefaultDir()
stop, err := app.ServeNodes(ctx, mux, dir, nodeseagull.Server(dir, &signingKey), compression.Nodes)
if err != nil {
    return err
}
defer stop()
```

Applications can also supply a policy directly.

```go
policy := rpc.Compression{Mode: rpc.CompressionDictionary, Dictionary: trainedBytes}
srv, err := server.New(storage, link, policy)
```

An omitted policy or `rpc.Compression{}` selects `zstd` for a regular registry and `off` for `Gateway.Control` or `Gateway.ControlExact`. The default worker behavior also applies to `app.ServeNodes(ctx, mux, dir, nodeseagull.Server(dir, &signingKey))`. An explicit policy wins. For example, pass `rpc.Compression{Mode: rpc.CompressionZstd}` as the final argument to enable Zstandard between the gateway and workers.

Startup rejects multiple policies, unknown modes, a missing or invalid dictionary for `zstd-dict`, or a dictionary assigned to another mode. The maximum file size is 1 MiB. The server validates and copies the dictionary. Changing an embedded dictionary requires a rebuild. Connected clients can obtain the dictionary, so train it on public or synthetic data without private messages or secrets.

### Clients

`client.Config.Compression` in Go and `SeagullChannelConfig.compression` in TypeScript set the maximum allowed mode. If unset, clients follow the server’s selection. Either side can choose `off` to disable compression in both directions. A maximum of `zstd` on either side prevents dictionary delivery.

```go
cfg.Compression = rpc.CompressionZstd
```

```ts
import { RpcClient } from '@seagull/rpc'
import { SeagullChannel } from '@seagull/rpc/seagull'

const channel = new SeagullChannel({ ...channelOptions, compression: 'off' })
const client = new RpcClient({ channel })
await client.connect()
```

A dictionary store allows reuse between sessions. Without one, the client downloads the dictionary into the active session’s memory. Set the maximum mode to `zstd` or `off` to prevent downloads.

Go supports an optional `client.Config.DictionaryStore`.

```go
type DictionaryStore interface {
    Load(ctx context.Context, hash string) ([]byte, error)
    Save(ctx context.Context, hash string, dictionary []byte) error
}
```

TypeScript supports an optional `SeagullChannelConfig.dictionaryStore`.

```ts
interface DictionaryStore {
  load(hash: string, signal: AbortSignal): Promise<Uint8Array | undefined>
  save(hash: string, dictionary: Uint8Array, signal: AbortSignal): Promise<void>
}
```

On a miss, Go returns `nil, nil` and TypeScript returns `undefined`. The store manages concurrent access, ownership of byte copies, and cancellation. A read error allows the client to fetch from the server. A write error leaves the verified dictionary in the current session.

## Channel negotiation

1. The client sends its upper limit as `Compression` in encrypted `_seagull.control.bootstrap`. The server returns the agreed mode in `_seagull.control.ready`, with `Dictionary{Hash, Size}` only for `zstd-dict`. Both control messages are always uncompressed.
2. Ordinary RPC is available immediately. While preparing the dictionary, the channel uses Zstandard without one. The client checks the local file’s size, full SHA-256 digest, and format. If the file is missing or invalid, it calls `_seagull.control.dictionary.get`.
3. The client prepares its decoder and sends `_seagull.control.dictionary.use` with `Hash` and `ChannelID`. The server checks the channel state, prepares its decoder, and enables dictionary encoding. The client starts using the dictionary after acknowledgment. The decoder accepts ordinary frames already in flight. A failed download leaves the channel on ordinary Zstandard.
4. Migration preserves the session mode. An auxiliary channel can offer the hash of the active dictionary. The server requires a match on the full SHA-256 digest. The internal Zstandard ID alone is insufficient. The new primary can complete negotiation in the background using `_seagull.control.attached`.

Go exposes actual state through `session.Endpoint().CompressionStats()` and `Gateway.Nodes()[id].Compression`. In TypeScript, `client.channelStatistics()` reports the agreed `compression` mode. `dictionaryHash` becomes nonempty once the active channel uses the dictionary.

## Broadcast frames

With the default MessagePack serializer and built-in compression, ordinary frames begin with `0` for MessagePack or `1` for Zstandard. `Sessions.Broadcast` and `BroadcastContext` also use the following prefix inside the same protected frame. Numbers are big-endian and string lengths are measured in bytes.

```text
02 | id:u64 | budget_us:i64 | parent_len:u16 | state_len:u16
   | traceparent | tracestate | flags:u8 | body
```

The prefix is 21 bytes plus up to 512 bytes for each of the two optional W3C fields. `id` must be nonzero. After `flags`, an ordinary or compressed MessagePack body contains `fn`, `args`, and `error = nil`. The shared body contains no recipient metadata, response, or stream number. The 64 MiB limit includes the prefix and the decompressed body.

Serialize event arguments once. Queues with the same events in the same order share a `Seagull.Batch` body. Each compression mode and full dictionary hash receives its own representation. Different queues can form different groups, so `[A, B]` and `[B, C]` have separate bodies and share the serialized arguments for `B`.

Each send carries its own ID, time budget, and trace context. Prefix and body are authenticated and encrypted together separately for each channel. Sharing happens before encryption. The garbage collector can reclaim shared bytes after all queues finish processing them. Independent `Broadcast` calls do not share an event cache.

## Signed context and key derivation

Version 5 framing uses the following labels.

- Handshake transcript prefix `seagull-handshake-v5|`
- Session HKDF info prefix `seagull-session-v5|`
- Directional and upload key prefix `seagull-v5|`
- Encrypted frame header starts with byte `5`
- QUIC TLS ALPN `seagull-v5`

The version 5 transcript appends the dictionary context after the server timestamp.

```text
uint16_be(len(client_offered_hash)) || ASCII(client_offered_hash) ||
uint16_be(len(server_selected_hash)) || ASCII(server_selected_hash)
```

Each length is 0 or 64. A decision without a dictionary still carries the context as four zero bytes. The Ed25519 signature covers both values. Omitting either value changes the signed transcript.

Session HKDF-SHA256 uses the DH secret with salt `client_nonce || server_nonce`. Its ASCII info is `seagull-session-v5|<server_key_id>|<client_timestamp>|<server_timestamp>` followed by the same dictionary context. This binds the derived key to both values. The [compatibility tests](compatibility_test.go) check the transcript and envelope.

## Resource lifetimes

Each channel has its own negotiation state. In Go, independent frames using the same dictionary share worker buffers for `EncodeAll` and `DecodeAll`. Each buffer pool permits up to eight concurrent operations of its kind, capped by `GOMAXPROCS`. Frames have independent compression histories. The last channel using a dictionary releases its resources. Browser `off` mode leaves Zstandard uninitialized.

A new upload records its hash in `UploadStreamHeader.DictionaryHash` and retains the selected mode until close. Additional RPC streams select the available dictionary at creation. Direct peer channels use Zstandard without the server dictionary, or `off` when either peer disables compression.

## Frozen fixtures

The [v5 baseline](testdata/v5/baseline.json) and [checksum manifest](testdata/v5/SHA256SUMS) cover DTOs, envelopes, and independent cryptographic vectors for dictionaryless, matched, and declined decisions. The v5 transcript, signature, KDF, and AES-GCM vectors were computed independently with Python cryptography and hashlib. The [v4 fixtures](testdata/v4/baseline.json) are retained as a frozen historical baseline.

`dictionary_sha256` in the handshake vectors is a fixed example input. The Go and TypeScript compression tests use the separate `testdata/v5/seagull.dict`. This 8192-byte dictionary was trained on 1024 synthetic packets of eight messages using a fixed generator seed. `TestV5FixtureChecksums` covers the dictionary and both sets of vectors.

To reproduce dictionary training, use Zstandard CLI 1.5.7 from the root of `seagull_example`.

```sh
work=$(mktemp -d)
go run ./test/vpslab/cmd/chatdict "$work/sample.dict"
cmp "$work/sample.dict" ../seagull-rpc/protocol/testdata/v5/seagull.dict
```
