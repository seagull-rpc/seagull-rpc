# Seagull wire protocol

**Status.** This document specifies the implemented protocol. The handshake uses version **5 or 6**. Frames and controls use version **5**. The version 6 profile is available with additional keys configured.

The specification defines how peers encode data, establish a protected physical channel, authorize an RPC session, migrate between transports, and transfer files through the standard Seagull channel. Private channel methods use the `_seagull.control.` prefix. The version labels below are part of the protocol. Older builds can be incompatible even if their numeric versions match.

“Must,” “must not,” and “reject” denote interoperability requirements. Defaults describe the Go implementation where specified. The application defines its RPC methods, credential format, and authorization policy. Business operations have no protocol-level exactly-once guarantee.

The [TypeScript client](https://github.com/seagull-rpc/seagull-rpc-ts/blob/main/README.md) supports WS and WebRTC, bidirectional RPC, notifications, uploads, and wire v5 conformance tests.

[Sessions and channels](#1-sessions-channels-and-streams) · [Handshake](#3-physical-channel-handshake) · [RPC encoding](#5-compression-and-messagepack-rpc) · [Migration, drain, and fallback](#7-channel-lifecycle-migration-drain-and-fallback) · [File transfer](#8-file-transfer-over-rpc) · [Upload streams](#9-upload-streams) · [Limits](#10-limits-and-timeouts) · [Conformance](#12-compatibility-conformance-and-observability)

## 1. Sessions, channels, and streams

`github.com/seagull-rpc/seagull-rpc/channel` defines one logical session channel through `Dialer`, `Listener`, and `Conn`. The channel owns establishment, protection, routing, cancellation, statistics, close, and independent bidirectional streams through `OpenStream` and `AcceptStream`. `client.New` accepts the dialer and `server.New` accepts the listener. The standard implementation in `github.com/seagull-rpc/seagull-rpc/channel/seagull` can migrate physical routes within the same logical channel without replacing the RPC session. The terms *physical channel*, *carrier*, and *route* describe this implementation. A custom `channel` can use its own wire protocol.

The framing, handshake, and protected-frame implementations are in `internal/seagull/wire`, `internal/seagull/standard`, and `internal/seagull/secureframe`. Public serializer and compressor interfaces are in `serialization` and `compression`. Trust and protection options are in `channel/seagull`. The standard protection driver ID is `seagull`. Configure a custom driver on both ends through `seagull.ClientConfig.Protection` and `seagull.ServerConfig.Protection`. Its `Handshake` must authenticate the peer before returning and respond to cancellation. A failure does not trigger automatic fallback to another protection driver. Confirmed format IDs must agree. Peers never download driver implementations from each other. The standard serializer ID is `msgpack`.

- A **logical session** starts after authorized bootstrap. It has a `SessionID`, a shared RPC endpoint, permissions, pending calls, and upload transfers.
- A **physical channel** has a `ChannelID`, a transport profile, its own handshake, keys, sequence counters, and dictionary negotiation.
- An **upload stream** is a separate bidirectional stream bound to the session and transfer generation. It belongs to the same logical channel. The standard channel can use a dedicated QUIC stream for the transfer.

```mermaid
flowchart TB
    S["Logical session · SessionID, endpoint, permissions, uploads"]
    S --> A["Active channel · new RPCs"]
    S --> C["Candidate · handshake, attach, cutover"]
    S --> D["Previous channel · drain and possible fallback"]
    A --> R["RPC carrier · requests, responses, controls"]
    A --> U["Upload streams · bound to transfer generation"]
    D --> P["Requests and streams already bound to this channel"]
```

New RPCs go through the active channel. A response uses the channel that received its request, even after cutover. Migration preserves the logical session, endpoint, and transfer state. Loss of all physical channels ends the session. Reconnect creates a newly authorized session.

The protocol roles `client` and `server` determine bootstrap behavior and cryptographic direction even if the physical connection is opened by the opposite role. In QUIC over ICE, the server is ICE controlling and dials QUIC. The client is ICE controlled and listens for QUIC. The `c2s` and `s2c` directions stay the same.

## 2. Encoding and transport framing

- Strings use UTF-8 and limits are measured in bytes.
- `id`, `Epoch`, `Generation`, and sequence numbers are exact `uint64` values. `Size` and `Offset` are `int64`. Other language runtimes must preserve the full range without rounding through JavaScript `Number`.
- Binary DTO fields use MessagePack `bin` values.
- The JSON handshake uses padded standard Base64 for keys, nonces, and signatures. QUIC signaling fingerprints have their own encoding.
- Map key order is insignificant. Field names and capitalization are significant. Protocol DTO fields without explicit tags use capitalized names such as `SessionID`, `ChannelID`, and `Generation`. RPC envelope keys are lowercase.

### 2.1. WebSocket

A transport frame occupies one logical WebSocket message.

| Type | Payload |
| --- | --- |
| `1` / text | JSON handshake |
| `2` / binary | Encrypted Seagull frame |

After the handshake, RPC and controls use encrypted binary messages only. WebSocket fragmentation does not affect these message boundaries.

### 2.2. Reliable streams and QUIC

QUIC uses TLS 1.3 with ALPN `seagull-v5`. The Seagull handshake and directional AEAD still apply.

A bidirectional RPC stream starts with the discriminator byte `0x00`. The reliable stream then carries the following frames.

```text
length: uint32BE | type: uint8 | payload: length bytes
```

`length` counts only the payload and must be nonzero. `type` is `1` for JSON and `2` for an encrypted frame. Readers assemble the full payload across packet boundaries and reject other types.

An upload stream starts directly with the framed JSON header in [section 9](#9-upload-streams). It has no `0x00` RPC discriminator. Closing the RPC carrier closes the physical channel. Closing an upload stream only ends that stream.

Transport profiles are opaque provider IDs. The standard bootstrap profile is `ws`. A session can use WebSocket for its entire lifetime.

## 3. Physical channel handshake

The standard handshake runs on every new physical route, including candidates. Before key establishment, only the JSON messages below are allowed. An alternative protection driver defines its own handshake.

### Signing key rotation

The application embeds the Ed25519 public key from `seagull/server.pub`. Standard server entry points open `.seagull/rpc.key` with `appdata.LoadServerKey`. It contains the current 32-byte seed followed by public rotation records. At startup, the server verifies the full history, the final key pair, and the presence of the build’s pinned key in the chain. The stock public and worker endpoints use the same `rotation.Signer`.

| Record field | Bytes | Format |
| --- | ---: | --- |
| Index | 4 | Big-endian uint32, 1 through 4096 |
| Previous key | 32 | Ed25519 |
| Next key | 32 | Ed25519 |
| Previous-key signature | 64 | Ed25519 |
| New-key signature | 64 | Ed25519 |

Both signatures cover ASCII `seagull-rpc/signing-key-rotation/v1`, one zero byte, and the first 68 bytes of the record. Each record is 196 bytes. The server stores the chain from its first transition. A client’s build pin can be in the middle of that chain.

1. On physical channel establishment, the client sends its latest verified key in `trusted_key` using standard Base64. A managed server rejects an absent or unknown point as `unknown_server_key` before checking the ticket or authenticating the user.
2. The server returns missing records in Base64 `key_proof`. For more than 32 missing records, the server sends batches of 32 in `key_rotation` messages on the same protocol version before the final response. The field is omitted if the key is current. The 16 KiB message limit still applies.
3. The client verifies lengths, order, previous keys, absence of loops, and both signatures in each record. It checks the handshake signature with the final key and completes every mandatory v5 or v6 validation before persisting transitions. An Ed25519 rotation leaves the separate v6 ML-DSA key in place.
4. The client retains verified transitions and verifies them from the build’s original pin on the next connection. Standard Wails clients and workers use `rotation.FileStore`. Browsers use IndexedDB if available. A custom Go client can supply `seagull.ClientConfig.KeyStore`. Without one, it retains the state in memory. Deleting the key store returns trust to the build pin.

`key rotate` extends the chain. Restart the server with the updated file. `key reset` generates an independent key pair with no transition, so deploy new builds of the server, clients, and workers. The public key verifies server identity. Client versions and permissions are verified separately. See the [server key commands](../cmd/seagull/README.md#server-key).

### Hybrid version 6 handshake

The Go server accepts a packed ML-DSA-65 private key of 4032 bytes in `seagull.ServerConfig.MLDSAPrivateKey`. Configure the trusted 1952-byte public key in `seagull.ClientConfig.MLDSAPublicKey` for Go or `serverMLDSAPublicKey` for TypeScript, where it accepts Uint8Array or Base64. Ed25519 keys and KeyID remain required. Obtain both trusted public keys before connecting. Keep the server’s private key in protected storage.

Without an ML-DSA key (`nil` or `undefined`), use version 5. With the key, use version 6 on every channel, including reconnect and migration. Automatic downgrade is forbidden. Stage deployments with separate v5 and v6 servers or migrate all clients of one server together.

Version 6 request and response messages use `version: 6`. The request adds `mlkem_public_key` (1184 bytes). The response adds `mlkem_ciphertext` (1088 bytes) and `mldsa_signature` (3309 bytes). JSON encoding uses padded standard Base64. The client generates a fresh ML-KEM-768 key pair per channel and the server encapsulates to it. Both signatures are required. In the formulas, `||` concatenates decoded bytes.

```text
proofInput6 = UTF8("seagull-resume-proof-v6|") || mlkem_public_key || proofInput5
signed6 = UTF8("seagull-hybrid-v6|") || mlkem_public_key || mlkem_ciphertext || signed5
signature = Ed25519.Sign(edPrivate, signed6)
mldsa_signature = ML-DSA-65.Sign(pqPrivate, signed6, context = empty)
root6 = HKDF-SHA256(ikm = mlkemSecret || x25519Secret,
                    salt = SHA256(signed6), info = UTF8("seagull-session-v6|"), length = 32)
```

For resumption, `signed5` already includes the ticket-ID suffix. The proof HMAC uses `proofInput6`. Root-key rotation uses `root6` and `signed6` in place of the v5 inputs. Authorization remains mandatory. Frame encoding, directional KDF, QUIC ALPN, and RPC encoding stay the same. See [measurements and the test harness](https://github.com/seagull-rpc/seagull-rpc-ts/blob/main/test/pqbench/README.md).

### 3.1. Version 5 request and response

Client to server.

```json
{
  "version": 5,
  "type": "handshake_request",
  "client_ephemeral_pub": "<Base64, decoded 32 bytes>",
  "client_nonce": "<Base64, decoded 12 bytes>",
  "timestamp": 1791500000,
  "compression_dictionary_hash": "<optional lowercase SHA-256 hex64>"
}
```

Server to client.

```json
{
  "version": 5,
  "type": "handshake_response",
  "server_ephemeral_pub": "<Base64, decoded 32 bytes>",
  "server_nonce": "<Base64, decoded 12 bytes>",
  "server_key_id": "<configured identity>",
  "signature": "<Base64 Ed25519 signature, decoded 64 bytes>",
  "timestamp": 1791500001,
  "compression_dictionary_hash": "<selected hash or omitted>"
}
```

These examples show message shape. For compatibility vectors, see [section 12](#12-compatibility-conformance-and-observability). `timestamp` is a nonzero Unix timestamp in seconds and may differ from the receiver’s current time by up to 30 seconds in either direction. `server_key_id` is 1–128 bytes. JSON is limited to 16 KiB before Base64 decoding. The Go implementation gives handshake reads and writes eight seconds.

Both endpoints generate fresh ephemeral X25519 keys and random 12-byte nonces. X25519 scalar clamping uses `priv[0] &= 248`, `priv[31] &= 127`, and `priv[31] |= 64`. The client verifies the expected `server_key_id` and Ed25519 signature against a server key pinned out of band. Application credentials do not establish that pin.

### 3.2. Compression selection

The gateway defaults to Zstandard without a dictionary for clients and disables compression by default for workers. These settings apply independently of WebSocket, WebRTC, or QUIC.

`LoadCompression` in `github.com/seagull-rpc/seagull-rpc/channel/seagull` reads `compression` and `node_compression`. Pass `settings.Clients` to `server.New(storage, link, settings.Clients)` and `settings.Nodes` to `app.ServeNodes(ctx, mux, dir, nodeseagull.Server(dir, &signingKey), settings.Nodes)`. See the [JSON and INI examples](../protocol/README.md#servers-and-workers).

| Server policy | Go | TypeScript client option |
| --- | --- | --- |
| Disabled | `rpc.Compression{Mode: rpc.CompressionOff}` | `compression: 'off'` |
| Zstandard without a dictionary | `rpc.Compression{Mode: rpc.CompressionZstd}` | `compression: 'zstd'` |
| Zstandard with a dictionary | `rpc.Compression{Mode: rpc.CompressionDictionary, Dictionary: data}` | `compression: 'zstd-dict'` |

Go’s `client.Config.Compression` sets a client limit using the same constants. When unset, the client accepts the server policy. Peers use the highest mutually allowed setting. The server rejects bootstrap without a compression mode.

With `zstd-dict`, the client verifies the complete SHA-256 digest and dictionary size, then downloads the dictionary in the background if necessary. `DictionaryStore` and `dictionaryStore` can retain verified bytes between sessions. RPC uses ordinary Zstandard while preparing the dictionary. An auxiliary channel may offer the active dictionary digest. The server confirms an exact match on all 64 lowercase hexadecimal characters or returns an empty field. See [compression configuration, framing, and cutover](../protocol/README.md).

### 3.3. Signed transcript and channel root

`||` concatenates bytes. `UTF8` and `ASCII` omit terminators. `uint16BE` and `uint64BE` encode unsigned values in big-endian order. Transcript timestamps are encoded as `uint64`. HKDF info uses decimal `int64` representations.

```text
dictionaryContext =
    uint16BE(byteLength(offeredHash)) || ASCII(offeredHash)
 || uint16BE(byteLength(selectedHash)) || ASCII(selectedHash)

transcript =
    UTF8("seagull-handshake-v5|")
 || serverEphemeralPub[32] || clientEphemeralPub[32]
 || clientNonce[12] || serverNonce[12] || UTF8(serverKeyID)
 || uint64BE(clientTS) || uint64BE(serverTS)
 || dictionaryContext

signature = Ed25519.Sign(serverSigningPrivateKey, transcript)
DH = X25519(localEphemeralPrivateKey, peerEphemeralPublicKey)

channelRoot = HKDF-SHA256(
    IKM = DH,
    salt = clientNonce || serverNonce,
    info = UTF8("seagull-session-v5|" + serverKeyID + "|"
                + decimal(clientTS) + "|" + decimal(serverTS))
           || dictionaryContext,
    length = 32
)
```

Each digest length is 0 or 64. Without a dictionary, `dictionaryContext` contains four zero bytes. Verify the signature before using the channel root. Keep the root, ephemeral private keys, credentials, and attach secret out of logs.

Subsequent sections use this derivation function.

```text
derive(key, purpose) = HKDF-SHA256(
    IKM = key, salt = nil,
    info = UTF8("seagull-v5|" + purpose), length = 32
)
```

### 3.4. Shared Go and TypeScript wire core and cryptographic resumption

Go and TypeScript clients follow the same sequence. Connect, perform the signed X25519 handshake, complete encrypted bootstrap and authorization, and open a fresh RPC session. Optional resumption modifies key derivation alone. The previous endpoint, pending calls, uploads, streams, and permissions are discarded. Storage, secret representations, and transport adapters can differ. Verification, rotation, fallback, and failure handling are shared.

Bootstrap uses a default shared budget of **20 seconds**, including one resumed attempt and one permitted fresh attempt. A configured timeout takes precedence. Individual peer read and write stages default to **eight seconds**. Transport profile selection is external policy. Resumption applies only to a new `ws` bootstrap. Other carrier attachments use the ordinary signed handshake.

`KeyID` must match the configured identity. The client verifies the signature with the trusted key or a validated successor. Neither a ticket nor an application credential grants trust to a new server key. A Go `channel.ErrServerKey` or TypeScript `ServerKeyError` calls for checking the address, build pin, and rotation history. Do not substitute another key or clear the ticket to repeat that attempt. Cancellation or exhaustion of the shared budget ends the attempt too.

**Ticket lifecycle.** Resumption is available with a suitable store and can be disabled. Go keeps the ticket in memory on the current `Client`. In the browser, TypeScript stores a non-extractable HMAC-SHA256 `CryptoKey` in IndexedDB, partitioned by server origin, configured KeyID, and account scope. Node or a browser without IndexedDB uses a full handshake. Raw ticket secrets and AES or transport keys are never written to plaintext storage. Go `Close` clears the in-memory secret. TypeScript `clearResumption()` deletes resumption state.

After the signed handshake, the client can send `BootstrapHello.ResumeRequested=true`. A server with `ResumptionIdentity` runs ordinary authorization first, then can send `ResumeID`, `ResumeSecret` (32 random bytes), and `ResumeExpiresAt` (Unix seconds) in encrypted `BootstrapReady`. Default lifetime is 30 minutes. The client verifies that all fields are present together, the ID is 1–128 bytes, the secret is exactly 32 bytes, and the expiration is in the future within the safe integer range `1..2^53−1`. It imports or stores the HMAC key and clears temporary raw bytes. A server without resumption omits these fields.

**Proof.** Each attempt generates fresh X25519 keys, a nonce, and a timestamp. The JSON request adds `resumption_id` and Base64 `resumption_proof`.

```text
proofMessage = UTF8("seagull-resume-proof-v1|" + ticketID)
  || clientEphemeralPub[32] || clientNonce[12] || uint64BE(clientTS)
  || uint16BE(len(UTF8(offeredDictionaryHash))) || UTF8(offeredDictionaryHash)
proof = HMAC-SHA256(ticketSecret, proofMessage)
```

The server atomically checks expiry, revocation, and proof and consumes the ticket only on a valid proof. A consumed ticket cannot be reused after a lost response. The response confirms `resumption_accepted=true` and signs the resumption context.

```text
resumeTranscript = ordinaryV5Transcript || UTF8("seagull-resume-sign-v1|" + ticketID)
mixing = HMAC-SHA256(ticketSecret, UTF8("seagull-resume-key-v1|") || resumeTranscript)
resumedRoot = HKDF-SHA256(ordinaryFreshX25519Root, salt=mixing,
                         info=UTF8("seagull-resume-rotate-v1"), length=32)
```

Acceptance must match the request mode. Verify Ed25519 over `resumeTranscript` and clear temporary root and mixing bytes. Directional keys and counters are fresh as in [section 4](#4-directional-aead-frames). The client sends current credentials in the encrypted bootstrap and the server matches the ticket identity to the authorization result. Resumed connections still need fresh SessionID and ChannelID values. Successful authorization can issue the next single-use ticket. A late operation cannot overwrite a newer ticket or publish a new active session after close.

**Fallback.** Ignore invalid or expired local tickets before sending. A rejected, consumed, revoked, or unknown ticket, or an invalid proof, permits exactly one full authorized handshake without a ticket within the same budget. If the channel is lost during resumption, ticket consumption is unknown and the same fallback applies. Signature or KeyID failure, cancellation, and the shared deadline override fallback. A peer I/O timeout permits fallback only while time remains. A rejected ticket is not a protocol downgrade. Business calls are never replayed. A credential rejection remains a rejection even if cryptographic resumption succeeds.

Current common synthetic vectors cover the HMAC proof message, signed resumption transcript, mixing value, and rotated root with the current labels. Historical test results do not establish compatibility with the current wire names.

## 4. Directional AEAD frames

```text
c2sKey = derive(channelRoot, "seagull-channel|c2s")
s2cKey = derive(channelRoot, "seagull-channel|s2c")

header = version:uint8 | direction:uint8 | sequence:uint64BE
nonce  = zero[4] || sequence:uint64BE
body   = payloadLength:uint32BE | payload | randomPadding[0..128]
frame  = header || AES-256-GCM(key, nonce, body, AAD=header)
```

The version is 5. Direction 1 is `c2s` and direction 2 is `s2c`. The header occupies 10 bytes, the nonce 12 bytes, and the GCM tag the last 16 bytes of ciphertext output. The payload contains the [compression envelope](#5-compression-and-messagepack-rpc). Padding is added after compression and authenticated with the body.

Each direction starts at sequence 1 and increments. The receiver rejects zero, replay, or any sequence less than or equal to the last accepted sequence. Gaps are allowed. Wrong version or direction, invalid tags, invalid lengths, and padding longer than 128 bytes are rejected. The receiver advances its sequence after successful AEAD and body framing checks, before decompression or MessagePack parsing. Counter overflow ends sending with that cipher.

Key and nonce pairs must not be reused. A new physical channel has a fresh root and counters. Upload streams use a separate derivation context. The carrier and its keys bind the frames to the session and epoch without repeating those identifiers in this header.

## 5. Compression and MessagePack RPC

With standard MessagePack and built-in compression, a single byte precedes the RPC body before encryption. Peers may negotiate other `serialization.Serializer` or `compression.Driver` implementations by ID. The remainder of this section describes the standard MessagePack format.

The Go `Serializer` accepts and returns `serialization.Envelope` by value. The envelope contains only fields the peer can send or receive. The RPC channel applies decoded fields to its local message, keeping the context, transport binding, and callbacks under local control.

| First byte | Remaining frame |
| --- | --- |
| `0` | Uncompressed MessagePack |
| `1` | Zstandard with or without the agreed dictionary |
| `2` | [Broadcast prefix and shared body](../protocol/README.md#broadcast-frames), whose body starts with 0 or 1 |

Reject all other values. Mode `off` also forbids 1 inside broadcast frames. Both Zstandard modes attempt compression only for MessagePack bodies larger than 1,024 bytes. If the result is not smaller, send the original bytes. Check the decoded size before MessagePack parsing. All modes use the same outer protected frame.

An ordinary RPC is a MessagePack map with these fields.

| Key | Type and meaning |
| --- | --- |
| `id` | `uint64`. Zero or absent means untagged |
| `fn` | Nonempty string for a request or control. Omitted on a response |
| `budget_us` | Optional remaining request time in microseconds |
| `stream_id` | Optional session-scoped stream cancellation identifier |
| `args` | Nested MessagePack request value |
| `result` | Nested MessagePack success value |
| `error` | `nil` or map `{Code: integer, Msg: string, Field?: string, ErrorID?: string}` |
| `reset` | Optional true marker in the final server response to a standalone ordinary RPC with a nonzero ID |

Requests may carry W3C `traceparent` and `tracestate` strings, each up to 512 bytes. These do not affect routing or permissions. For streams the initial method request carries trace context. In Go, a context-scoped provider handles propagation. The supplied implementation uses OpenTelemetry. A custom `telemetry.Provider` can implement `telemetry.Propagator`.

The Go encoder omits zero IDs, empty methods, and absent arguments or results. It writes `error: nil` on success. Arguments and results are nested values. Binary DTO fields use MessagePack `bin`. Error keys use the exact capitalization shown, including in the sample `serialization/jsoncodec` implementation. `Field` identifies a validation field. `ErrorID` optionally links the error to diagnostics. With Go telemetry enabled, the diagnostic implementation generates it as 32 lowercase hexadecimal characters. Read it with `rpc.ErrorID(err)` in Go or `RpcError.errorID` in TypeScript. The structured log field is `error_id`. The endpoint that detects send, transport, or result decode failure may generate its own ID. This ID carries no retry semantics.

The following diagnostic notation represents MessagePack.

```text
request:  {id: 7, fn: "Arith.Add", args: {A: 1, B: 2}, error: nil}
response: {id: 7, result: {C: 3}, error: nil}
failure:  {id: 7, error: {Code: 1, Msg: "..."}}
```

RPC is bidirectional. Each end manages its own request IDs and matches responses to pending calls. An ordinary response has a nonzero ID and a result or error. Untagged requests and controls have no correlated response. Dedicated upload streams use a separate sequential exchange of untagged chunks and results.

A pending request is bound to its physical channel. Responses from another channel cannot complete it. Go’s local `Message.ChannelID` and `Message.Context` are not wire fields. Canceling the local wait does not confirm that the peer skipped execution.

### JSON values in MessagePack

An application Go type implementing `MarshalJSON() ([]byte, error)` is
encoded as a MessagePack string containing its UTF-8 JSON text. Seagull
validates the JSON and preserves its bytes, including numeric literals.
The receiver uses `UnmarshalJSON([]byte) error`. The JSON pair takes
precedence over existing binary, text, and MessagePack methods.

Before loading client runtimes, rpcgen checks that every application
type with `MarshalJSON` in a request or response also implements
`UnmarshalJSON`. This applies to nested fields, events, streams, and all
client languages, including Go-only projects and node contracts. The check
treats values handled by a whole-value codec as leaves and applies the JSON
pair requirement to those leaves. A Go type with a binary codec and no `MarshalJSON` keeps its existing encoding.
Browser generation requires a JSON pair for such a custom type.

A nil pointer is MessagePack nil. `time.Time` uses the timestamp extension
and `json.RawMessage` uses its binary representation. Compression applies
to the enclosing message.

**Breaking change for DTOs that use a JSON codec.** The envelope,
serializer ID, frame versions, and handshake are unchanged. Upgrade
the Go server, workers, and all generated clients together for affected
contracts. During a rolling deployment, keep those contracts on a pool
of upgraded peers or enable them after all participating peers have been
upgraded. There is no per-type capability negotiation.

### Floating-point fields

Go decodes MessagePack integers and both float widths into `float32` or
`float64` fields. A finite value outside the float32 range is an error.
Values within range round to the destination precision. IEEE NaN and
positive and negative infinity use the standard MessagePack float codes.
This adds accepted inputs without changing the encodings produced by Go.

Update the Go server and workers before deploying generated TypeScript
clients that send fractional float32 values. Older Go decoders can reject
the float64 code used by JavaScript.

### Cancellation and deadlines

Each direction declares cancellation support separately. `CancelRPC: true` in `BootstrapHello` means the client receives server cancellation. The field in `BootstrapReady` means the server receives client cancellation. If absent, the sender uses the legacy format. Nested RPCs use the existing channel and ordinary envelope.

- A positive `budget_us` specifies the remaining relative time. Go unary RPC also has a ten-second server limit. A value of -1 allows cancellation without a separate deadline. Zero or absent keeps the previous behavior. Streams do not inherit the implicit unary limit.
- `_seagull.control.cancel` is an untagged message with `id=0` and `args={ID: uint64, Stream: bool}`. Unary and batch cancellation addresses the original ID on its original carrier, even during migration. Batch children inherit cancellation. Streams use the session-scoped `stream_id`, since each dedicated RPC stream uses `id=1`.
- Correlated control calls such as dictionary, file, speed test, and `driver.*` calls also carry `budget_us` and a cancellation context. The receiver associates the ID with the original physical channel before reading the next frame. Control calls have no implicit ten-second unary limit. Canceling one waiter of a shared speed test does not stop the other waiters.
- After acceptance, transfer and session contexts govern upload start, writes, resumption, finalization, and explicit abort. Canceling one control call does not destroy the transfer. If a response is lost, recover state by ID and generation. Cancellation cannot undo a completed action.
- Loss of a physical channel cancels its handlers. When Go is writing an already formed frame on the shared channel, it finishes within the transport limit before sending cancellation. This keeps neighboring RPC frames intact. A late response leaves the caller’s output untouched. After 1024 unanswered cancellations, the next such cancellation closes that physical channel.
- Handlers must check `r.Done()` and pass the context to dependencies. The owner combines the original context with the shorter callback budget. Code 408 reports deadline expiration, and 499 reports cancellation. In Go these support `errors.Is` with the corresponding context errors. Side effects may already have occurred.

### Sign-out acknowledgment and session reset

1. Only the session owner can accept `Session.Reset` or `Session.ResetAfter`. A batch, stream, or untagged request cannot initiate a reset. The owner blocks new `Request.WithIdentity` operations, waits for accepted protected operations, and waits for their replies to be written. This includes the shared result of a batch and the final result of a stream.
2. After waiting, `ResetAfter` can revoke the application ticket. If the callback returns an error, the session remains active. Otherwise, the server clears local state, disables service on the old session, and marks the response with `reset: true`. This marker remains set if encoding the method result fails.
3. The client checks the response ID. It must match an active request or a known request that was canceled while waiting. A late acknowledgment still initiates reset and does not finish the original call a second time. An unknown ID or a control reply cannot request a new session.
4. The client closes the old session and reconnects. The server allows up to three seconds to deliver the final reply, while access to the old session is already closed. The new session has a fresh ID, initial role, store, and session key, including after transport resumption.
5. If reconnection fails, Go reports `client.ErrReconnect` through `errors.Is` and TypeScript reports `SessionResetError`. These indicate that the old session ended. If the server also returned a method error, Go exposes it through `errors.As`, and TypeScript exposes the accompanying reconnection error as `RpcError.resetError`. Reconnect without replaying the method.

Go retains up to 4096 interrupted request IDs that could still receive responses. TypeScript retains up to 4096 IDs that may acknowledge a reset. Exceeding this limit ends the session. The standard Go channel additionally limits unanswered cancellations to 1024 per physical route.

### 5.1. RPC batches

`Seagull.Batch` uses one ordinary wire v5 RPC request and one response, with the existing MessagePack envelope and frame type. The method is reserved by the library.

```text
request: {
  id: 17, fn: "Seagull.Batch",
  args: { Calls: [
    { Method: "Invoice.Get", Args: {ID: "a"} },
    { Method: "WriteOffAct.List", Args: {Location: "b"} }
  ] }, error: nil
}
response: {
  id: 17, result: { Results: [
    { Result: {ID: "a"}, Error: nil },
    { Result: nil, Error: {Code: 0, Msg: "..."} }
  ] }, error: nil
}
```

- A batch carries 1–128 operations. An empty public client API call returns an empty result without a network request.
- The server processes up to eight nested methods concurrently and returns results in `Calls` order. Execution order is unspecified. Individual failures leave the other results available.
- Every nested method uses normal registry, permission, error mapping, and telemetry. Nested controls and recursive `Seagull.Batch` are forbidden.
- Batches have no atomicity, rollback, retry, or dependency guarantees. If the transport fails, some operations may already have run. There is no automatic replay.
- The overall decoded message size is still limited to 64 MiB.
- A peer that does not support `Seagull.Batch` returns the ordinary unknown-method error using the same wire format. The session can remain open.

```go
var invoice Invoice
var acts []WriteOffAct
failures, err := session.CallBatch(ctx, []rpc.BatchCall{
    {Method: "Invoice.Get", Args: invoiceID, Reply: &invoice},
    {Method: "WriteOffAct.List", Args: filter, Reply: &acts},
})
// err reports failure of the batch. failures[i] reports an individual operation.
```

Go also provides `Endpoint.CallBatchContext`, `Endpoint.CallBatch`, and `client.Client.CallBatch`. TypeScript `RpcClient.callBatch()` returns `{result}` or `{error: RpcError}` entries in input order. Batch calls work in either direction of an authorized session.

## 6. Authorized bootstrap

After the handshake on the bootstrap channel, the client sends an encrypted untagged request.

```text
fn: "_seagull.control.bootstrap"
args: {Credentials: bin, Profiles: [string, ...], Serializer?: string,
       Protection?: string, Compression?: string, CancelRPC?: bool,
       ResumeRequested?: bool}
```

`Credentials` is an opaque application value of up to 8 KiB. `Profiles` lists 1–32 distinct provider IDs of 1–128 bytes each and includes the carrier’s current profile. Decoded bootstrap size is limited to 16 KiB.

The server calls application `Config.Authorize(ctx, credentials)` to obtain an authorized context, permissions, and cleanup. HTTP middleware can gate a WS upgrade. Application RPC dispatch only begins after RPC bootstrap authorization succeeds.

The server returns an encrypted untagged message.

```text
fn: "_seagull.control.ready"
args: {SessionID: string, ChannelID: string, Serializer?: string,
       Protection?: string, Compression?: string, Role?: string, CancelRPC?: bool,
       BufferProfile?: string, Dictionary?: {Hash: string, Size: int},
       WSServerIP?: string, ResumeID?: string, ResumeSecret?: bin,
       ResumeExpiresAt?: int64}
```

Both IDs are opaque, nonempty strings of up to 128 bytes. Go uses UUIDs, but the format accepts other IDs. This physical channel becomes active. `Serializer`, `Protection`, and `Compression` confirm the negotiated formats. `CancelRPC` confirms support in the corresponding direction. The ticket fields appear only when configured. Behind a proxy, `WSServerIP` may be the internal WS server address. The application defines permissions, expiration, revocation, and the format of auth errors. The session ID grants no access to a closed session.

## 7. Channel lifecycle, migration, drain, and fallback

`seagull.NewClient(seagull.ClientConfig{...})` bootstraps over WS and advertises the configured upgrade profile. An empty Go `Upgrade` selects QUIC. `seagull.WS`, `seagull.WebRTC`, and `seagull.QUIC` select the named route. `seagull.NewServer(seagull.ServerConfig{...})` configures the listening channel, its providers, and their priorities. The browser uses WebRTC when available. Route changes, draining, and fallback all run within one logical channel.

The server starts `upgradeLoop` after opening the session. It tries mutually supported profiles with higher priority immediately and again at one-second intervals, with at most one attempt underway per session. Go `Session.Stats()` returns a consistent snapshot. `Transport` names the active profile, `PathID` identifies the route, `Epoch` counts switches, and `Resumed` reports cryptographic resumption. `Changed` closes on route change or shutdown. Track `Epoch` to detect a return to the same transport profile.

### Private channel-driver calls

A custom driver receives `channel.Session.Controls` after successful `ClientOptions.Open` or `ServerOptions.Open`. Register handlers after `Open`, normally before `Ready`, and start calling after both peers are ready. This capability belongs to the session and fails after it closes. It uses the public channel package.

```go
type Probe struct{ Value string }

err := channel.BindControl(session.Controls, "probe", func(ctx context.Context, q *Probe) (Probe, error) {
    return Probe{Value: q.Value}, nil
})
if err != nil {
    return err
}
// Call after both peers are ready and the other endpoint has registered probe.
var result Probe
err = session.Controls.Call(ctx, "probe", Probe{Value: "hello"}, &result)
```

Here `session` comes from `Open` and `ctx` belongs to the driver. Names match `[A-Za-z][A-Za-z0-9_-]{0,63}`. `attach` and `attached` are reserved. Duplicate registration does not replace the handler. Handler errors and panics are reported in sanitized form. Cancellation and deadlines reach the handler when the other endpoint supports them. Standard Seagull carries the call as a correlated `_seagull.control.driver.probe` RPC with arguments and results in the negotiated serializer. Custom channels define their own wire format. The TypeScript driver receives `ChannelControls` with `register` and `call`. Register before connection setup finishes.

Application `Client.Call`, `Endpoint.Call`, `CallContext`, `Go`, batch, and `OpenStream` reject reserved `_seagull.control.*` names. Built-in transport operations use `_seagull.control.driver.<profile>.<method>`.

### 7.1. Route control envelope

After ready, encrypted untagged RPC carries route control.

```text
fn: "_seagull.control.route"
args: {
    Kind: string, ChannelID: string, Profile: string,
    Epoch: uint64, Secret: bin, Data: bin
}
```

This is `protocol.Control`. Unused fields have zero values. `ChannelID` and `Profile` are limited to 128 bytes, `Secret` to 32 bytes, and `Data` to 16 KiB. A prepare message has exactly 32 random secret bytes. `Epoch` identifies the session’s route transition and is independent of an upload’s `Generation`.

| `Kind` | Meaning |
| --- | --- |
| `prepare` | Server offers a candidate `ChannelID`, `Profile`, new `Epoch`, and `Secret` |
| `signal` | Transport-specific data for the current offer |
| `attached` | Client confirms the candidate handshake and attach finished |
| `commit` | Server requests cutover to the candidate |
| `committed` | Client acknowledges commit on the previously active channel |
| `active` | Server confirms activation on the new channel |
| `failed` | End the current negotiation |
| `drained` | This peer has no more pending calls or holds on the old channel in this epoch |
| `fallback` | Server selects a live replacement channel and assigns a new epoch |
| `fallback-ready` | Client acknowledges fallback on the selected channel |

The server serializes offers and selects a mutually supported profile with higher priority. The client never activates an unknown provider. A stale candidate or epoch cannot complete a current migration.

### 7.2. Attach and cutover

The candidate performs a new signed handshake. The client sends encrypted `_seagull.control.attach` with `args: {SessionID: string, Secret: bin}` on the candidate carrier. The server verifies SessionID and compares the current offer secret in constant time, then responds on that carrier with `_seagull.control.attached` without arguments. Credentials are not submitted again. The candidate proves access with the secret from the authorized session.

`_seagull.control.attached` on the candidate and `Kind: "attached"` on the old route are separate messages.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    S->>C: old: prepare(channel, profile, epoch, secret)
    C->>S: old: signal if needed
    S->>C: old: signal if needed
    C->>S: candidate: handshake_request
    S->>C: candidate: signed handshake_response
    C->>S: candidate: _seagull.control.attach(SessionID, Secret)
    S->>C: candidate: _seagull.control.attached
    C->>S: old: route attached(channel, epoch)
    S->>C: old: route commit(channel, epoch)
    C->>S: old: route committed(channel, epoch)
    Note over S: Switch(candidate, epoch)
    S->>C: new: route active(channel, epoch)
    Note over C: Switch(candidate, epoch)
    Note over C,S: old: replies, existing streams, and drain
```

The client switches only after `active`. An upload sender also waits for cutover to settle before selecting the new route. Candidate failure closes that carrier while preserving a healthy active carrier. A failure after the server switches can cause fallback to another live route.

### 7.3. Drain

After cutover, new RPCs use the new channel. The old one continues serving existing incoming and outgoing requests and held upload streams. Local drain means zero pending calls and holds. Normal close also requires the peer’s `drained` for the same epoch. An early peer acknowledgment is retained until local drain finishes.

The default Go drain deadline is one minute. After the deadline the channel closes and its unfinished calls fail, even with pending work. A stale acknowledgment or timer cannot close a route that fallback reactivated in a new epoch. An upload lease keeps a route open for drain within the same deadline.

### 7.4. Fallback and reconnect

If the active channel is lost, the server selects a healthy route, increments the epoch, sends `fallback(ChannelID, Epoch)` over that route, and switches after the write succeeds. The client accepts the new epoch, switches, and sends `fallback-ready` on the selected channel. The server does not wait for that acknowledgment before switching. A draining route can become active again. Selection need not choose the highest-priority provider.

The session survives while any healthy carrier remains. Loss of all carriers ends the endpoint and its uploads. Reconnect performs a new handshake and bootstrap. [Cryptographic resumption](#34-shared-go-and-typescript-wire-core-and-cryptographic-resumption) also creates a new authorized session. Pending RPCs and uploads cannot cross sessions. A transport failure may mean only the reply was lost, so unfinished business calls are never replayed automatically.

### 7.5. QUIC over ICE signaling

The ICE provider sends UTF-8 JSON in `Control.Data`.

```text
{ICE: {Ufrag: string, Password: string, Candidates: [string, ...]},
 Fingerprint: string}
```

Candidates use ICE candidate strings. Fingerprint is the SHA-256 digest of the first certificate’s DER bytes, encoded as unpadded Base64 RawURL. This signaling travels in encrypted session control messages and the peer verifies the presented transport certificate fingerprint.

STUN and STUNS configuration belong to the provider. `quic.Config.HostOnly=true` advertises local candidates without STUN. This is the standard channel’s default when no explicit STUN list is supplied. Otherwise, an empty `quic.Config.STUNServers` uses `stun:stun.cloudflare.com:3478` and `stun:stun.l.google.com:19302` on both ends. A nonempty list replaces these addresses. The current provider does not support TURN. Direct QUIC bootstrap uses configured TLS trust and still runs the Seagull handshake and authorized bootstrap.

### 7.6. Peer streams

`Client.OpenPeerStream(ctx, targetID, method, args)` opens a stream to another active session. The recipient registers the method in its `PeerRegistry`. `rpc.Request.PeerID` carries the sender ID authenticated by the server. The handler’s session is local and read-only. Use `CallPeer` and `rpc.BindPeer` for calls without a byte stream.

The internal methods use the prefix `_seagull.control.driver.peer.`.

1. Through `plan`, the server checks sender permissions and `AllowPeer`. Through `check`, the recipient verifies that the method exists and permits the request.
2. A direct route needs the same active provider and `PeerDriver` support at both ends. WS yields no direct plan, so skip step 3.
3. Through `offer` and `accept`, the server relays provider signaling. The recipient returns an answer and one-use stream protection key. Signaling trusts the server. Direct stream bytes travel between the clients.
4. If direct routing is unavailable or fails to establish, `relay` and `incoming` bridge two separate streams through the server. Each leg uses its own session’s active transport. The relay can read the stream content.
5. After `connected`, the initiator sends only the negotiated method. Ordinary streaming RPC then applies, including independent write completion. From this point onward, there is no automatic retry.

### 7.7. Streaming RPC frames

Each call occupies its own driver stream. QUIC uses a stream with the initial text marker `seagull.stream/1`. WebRTC uses a separate ordered DataChannel. On WS the client opens an extra socket to the server, completes a handshake, and attaches through a single-use ticket. Every such channel has independent keys and counters. Session values belong to the logical endpoint.

| Sender | Envelope |
| --- | --- |
| Initiator | `id=1`, `fn=Service.Method`, and `args` containing the request |
| Recipient | Untagged `fn=_seagull.control.stream.ready`, or an error response for ID 1 |
| Writer | Untagged `fn=_seagull.control.stream.data` with `args={Data: bin}` of 1–32768 bytes |
| Side finishing its writes | One untagged `fn=_seagull.control.stream.fin` |
| Recipient | `id=1`, no `fn`, and the final `result` or `error` |

Only the initiator sends data on a one-way stream. Each side can write independently in duplex mode. FIN ends one direction and the handler reads to EOF. Cancellation closes the dedicated route. After FIN, the recipient continues watching for disconnect until the call finishes. On a reusable carrier, the next message waits for completion of the previous response. An ordinary `CallPeer` carries all request data in `args` and sends FIN without data frames. Unexpected data frames are rejected.

### 7.8. In-process events

`Sessions.Broadcast` enqueues the event in a FIFO queue for every recipient. A single event goes out as soon as possible with its own acknowledgment. When several are already queued, the sender takes up to eight without waiting to fill the group. It sends `Seagull.Batch` with `OrderedEvents: true` and `Calls`. Go and TypeScript execute these handlers sequentially and verify permissions for each. After the last success, the reply contains `{Delivered: N}`. The sender waits for that reply before dispatching more from the queue. Ordinary `CallBatch` still runs independent calls in parallel.

`Broadcast` returns after enqueue. A zero-value `rpc.Sessions` holds 64 events beyond the active group. Use `rpc.NewSessions(512)` for another capacity. Zero or negative input selects the default. Queues reference the same event object, which the application must keep immutable after publishing.

Call `BroadcastContext` once per data variant. Recipient filtering runs per session. Arguments are serialized once per event, even when recipients see it in different batches. Identical groups in identical order share a MessagePack body and one compressed body per mode and full dictionary digest. IDs, time budgets, traces, encryption, and acknowledgments stay per send. The shared cache lasts only for this broadcast and is not used by independent `Call` requests.

In developer mode, compare stages `broadcast.item` (arguments), `encode` (body), `compress` (compressed result), `compress.pass` (small frame), `compress.fallback` (no size improvement), `compress.off`, `broadcast.reuse` (cached body), and `broadcast.header` (per-request prefix). Counters apply to one endpoint and direction. `broadcast.item` time is already included in `encode`.

A group has four seconds total. The first handler error stops later handlers. Overflow, failure, or an incomplete or overdue acknowledgment ends the session. Successful handlers are not rolled back. Splitting a batch into individual calls is allowed only after a local error with confirmed `NotSent()`, for example when a group exceeds the frame limit. An uncertain write is never replayed. Upgrade servers and clients together.

The queue ends with the session. Applications coordinate publication order from concurrent publishers and own event journals and replay. [Chat](https://github.com/seagull-rpc/seagull_example/blob/main/internal/service/events.go) reads the journal by monotonically increasing ID through one dispatcher.

## 8. File transfer over RPC

An upload belongs to an authorized session. Its **content ID** (`Hash`) is the lowercase SHA-1 hex40 digest of raw content. The **transfer ID** (`ID`) is chosen by the client and tracks state and idempotency independently of the content digest. `SHA256` is a second raw-content digest, encoded as 32 bytes of `bin`. `Size` is the exact byte count.

### 8.1. Controls and DTOs

The following private `_seagull.control.file.*` messages use correlated IDs, results, and errors. Replies travel on the physical route that carried the request. These controls belong to Seagull, outside the application registry. Use `client.Upload`, `RpcClient.upload`, or their helpers. The library applies role rules for `FileUploader.Exists/Begin/Chunk/Resume/Finish/Abort` and permissions for the destination `FileStorage`.

The following field names are exact. Braces represent nested MessagePack maps.

| Method | `args` | Successful `result` |
| --- | --- | --- |
| `_seagull.control.file.exists` | `{Destination, Hash}` | `{Exists: bool}` |
| `_seagull.control.file.begin` | `{ID, Meta: {Destination, Hash, Size, SHA256}, ChannelID}` | `UploadState` |
| `_seagull.control.file.chunk` | `{ID, Generation, Offset, Data: bin}` | `UploadState` |
| `_seagull.control.file.resume` | `{ID, ChannelID, ResumeID, Generation}` | `UploadState` |
| `_seagull.control.file.finish` | `{ID, Generation}` | `{Hash}` |
| `_seagull.control.file.abort` | `{ID, Generation}` | Empty map `{}` |

```text
UploadState = {
    ID: string, Generation: uint64, Offset: int64,
    ChunkSize: integer, ChannelID: string, Stream: bool,
    Complete: bool, File: {Hash: string}
}
```

`Destination` is an application storage selector of up to 1024 bytes. `ID` and `ResumeID` are nonempty strings of up to 128 bytes. `Hash` is exactly hex40 and `SHA256` is exactly 32 bytes. A size must be nonnegative and within the server’s cap. The application authorizes both destination access and content lookup. Knowing a hash does not grant read access.

The Go sender computes SHA-1, SHA-256, and size before querying `Exists`. A hit returns the content ID without starting a transfer. Stores without lookup support can return a miss and accept the upload normally.

### 8.2. Begin, offsets, and generations

A new `Begin` reserves generation 1 at offset 0. The request needs a healthy channel in the session. The Go sender chooses a stable active route. Repeating `Begin` with the same ID and exact metadata returns the current state, even after completion. Changed metadata for an existing ID or a request to begin an aborted transfer is rejected.

`Offset` is the contiguous prefix confirmed by the receiver. A chunk starting at that offset extends the prefix. Reject gaps, partial overlaps, oversized chunks, and data past the declared size. Repeating a chunk entirely within the confirmed prefix returns the current state without writing or comparing those previously stored bytes. The sender must replay the same bytes. `Finish` verifies the final digests.

After a migration, `Resume` binds unfinished work to a healthy active route, preserves the prefix, advances the generation, and closes the old stream. Generation checks reject stale writers, chunks, and aborts. A new `ResumeID` requires the current generation. Retrying the same `ResumeID` on the same channel is idempotent. For a lost acknowledgment, that same `ResumeID` may be retried on another active channel even with the old generation, creating a new generation. Reject `uint64` overflow. Completed transfers return their existing state and aborted transfers cannot resume.

### 8.3. Finish, abort, and publication

To finish an incomplete transfer, the receiver checks its current generation, exact declared size, SHA-1, and SHA-256. A size or digest mismatch aborts the transfer. After successful verification only, the receiver invokes the application sink’s `Commit`, which must publish the content atomically. `StoredFile.Hash` must equal `Meta.Hash`. Retrying a completed transfer returns its stored result without another commit, even with an old generation.

`Abort` cancels only the matching generation and releases temporary resources. A stale abort leaves the newer generation active and completed content remains published. An abort arriving before a new `Begin` can leave a generation-1 tombstone to suppress a late begin. Idle timeout or session closure removes unfinished transfers.

## 9. Upload streams

`UploadState.Stream = true` indicates a channel with dedicated stream support. On QUIC, the sender opens a new bidirectional stream and writes a framed JSON message with type 1 and no RPC discriminator.

```json
{"ID":"<transfer ID>","Generation":1,"StreamID":"<fresh stream ID>","DictionaryHash":"<hash or empty>"}
```

This header belongs to an already authorized QUIC connection. The receiver checks the transfer, channel binding, generation, absence of another writer, and uniqueness of `StreamID` within the generation. `StreamID` is 1–128 bytes and must never repeat in the same generation. Go allows up to 128 distinct stream IDs per generation. The header read deadline is eight seconds. `Resume` closes the old stream and starts a new generation.

After the header, the stream uses type 2 frames with a dedicated cipher.

```text
uploadMaster = derive(channelRoot, "upload-master")
purpose = "file|" + decimal(byteLength(ID)) + ":" + ID
        + "|" + decimal(Generation)
        + "|" + decimal(byteLength(StreamID)) + ":" + StreamID
streamRoot = derive(uploadMaster, purpose)
c2sKey = derive(streamRoot, "seagull-channel|c2s")
s2cKey = derive(streamRoot, "seagull-channel|s2c")
```

The AEAD format is unchanged. Each direction’s counters start at 1 independently of the RPC route and other streams. The header’s dictionary hash is fixed for this stream’s lifetime. Route changes do not change it. An absent field retains inheritance from the channel for compatibility. The KDF length prefixes distinguish ID boundaries.

The sender sequentially writes untagged `fn: "chunk"` with `args: UploadChunk`. The receiver returns an untagged `result: UploadState` or `error` on the same stream. The next chunk uses the confirmed offset. Decoded stream messages are limited to `ChunkSize + 4096` bytes. Chunk permissions also apply on the stream path, which does not dispatch application RPCs. `Finish`, `Resume`, and `Abort` remain session RPC controls.

The stream holds a channel lease until close. A stream failure can be handled through upload controls without closing the channel. A new writer must use a fresh StreamID in the current generation. Stale streams cannot append after `Resume`.

## 10. Limits and timeouts

KiB and MiB use powers of 1024. These are the Go reference limits and defaults. The server enforces configurable upload limits.

| Item | Limit |
| --- | --- |
| Handshake JSON | 16 KiB, with an 8 s read/write deadline |
| Handshake freshness | ±30 s |
| Decoded RPC MessagePack | 64 MiB |
| Compression envelope | 64 MiB + 1 byte |
| Encrypted carrier allocation cap | Compression envelope cap + 256 bytes |
| Actual AEAD overhead | 30–158 bytes for header, length, tag, and padding |
| Decoded bootstrap / credentials | 16 KiB / 8 KiB |
| Profiles | 1–32 unique values of 1–128 bytes |
| Control Data / Secret | 16 KiB / up to 32 bytes, exactly 32 for prepare |
| Go unary and batch calls | Up to 10 s, subject to a shorter call budget |
| Drain deadline | Default 1 minute |
| Uploaded file size | Default 512 MiB, configurable |
| Upload chunk size | Default 64 KiB, configurable up to 1 MiB |
| Unfinished concurrent uploads | Default 1, configurable up to 16 |
| Retained transfer IDs | Up to 1024 per session including completed transfers and tombstones |
| Upload idle timeout | Default 1 minute, configurable |
| Distinct upload stream IDs | Up to 128 per generation |

The carrier cap bounds allocation. Exact AEAD lengths, padding, and decoded payload limits still apply. Negotiation budget, QUIC idle and keepalive settings, and operation contexts are configurable.

## 11. Errors and recovery

A wrong handshake version, type, signature, key ID, or dictionary selection, malformed framing, AEAD or replay failure, and decoded size violations abort the respective exchange. Application RPC rejection uses `error: {Code, Msg, Field?, ErrorID?}`. The application defines its numeric business codes. Do not infer retry policy from `Msg`.

| Event | Recovery |
| --- | --- |
| Candidate negotiation fails | Send `failed`, clean up the candidate, and retain a healthy active route |
| Active route lost with a healthy carrier available | Fall back with a new epoch |
| All routes lost | Authorize a new session |
| Application RPC delivery unknown | Report failure. Retry only if application semantics allow it |
| Upload chunk acknowledgment lost | Use the receiver-confirmed offset and `Resume`. Local writes do not confirm bytes |
| Begin or Resume acknowledgment lost | Retry idempotently with the same transfer ID or ResumeID |
| Upload canceled | Abort the matching generation and clean up temporary storage |

Upload recovery operates independently of general RPC retry. A transport write confirms neither a server transaction nor application publication. After a session ends, its transfer IDs cannot resume in a new session.

## 12. Compatibility, conformance, and observability

Wire v4 and wire v5 are incompatible. The version is checked strictly, and the v5 transcript, KDF, and QUIC ALPN use v5 labels. V4 required a built-in dictionary. Unknown profiles are never selected for migration. A new provider can retain the existing RPC DTOs by preserving the carrier and channel contracts.

The [shared v6 vector](../protocol/testdata/v6/baseline.json) extends the no-dictionary v5 transcript. Go and TypeScript read the same JSON containing the synthetic seed, public keys, ciphertext, both expected signatures, transcript hash, and root. The fixtures verify interoperability.

The frozen [v5 vectors](../protocol/testdata/v5/baseline.json) and [checksums](../protocol/testdata/v5/SHA256SUMS) cover handshakes without a dictionary and with accepted or declined offers. They cover the transcript, Ed25519 signature, root, directional keys and frames, and MessagePack DTOs. The handshake vectors contain an example dictionary digest. Compression tests use a separate [dictionary trained on synthetic messages](../protocol/README.md#frozen-fixtures). An implementation in another language must reproduce the required bytes, types, and state transitions. These local fixtures do not establish WAN or NAT interoperability or constitute an independent security audit.

Run the reference suite from the repository root.

```sh
GOWORK=off go test ./... -count=1
GOWORK=off go test -race ./... -count=1
```

`Endpoint.CompressionStats()` and `Gateway.Nodes()[id].Compression` return `CompressionStat{Known, Enabled, Algorithm, DictionaryHash}`. `Algorithm` is `off` or `zstd`. A nonempty dictionary hash means the active channel is already using that dictionary. If the channel state is unavailable, `Known` is false. See the [framework guide](../README.md) for scaffolding and generator configuration.

## Internal speed tests

The library controls `_seagull.control.speedtest.download` (`{Size}` to `bin`) and `_seagull.control.speedtest.upload` (`{Data: bin}` to `{Received}`) use the active encrypted route and require an authorized session. Each request can transfer up to 256 KiB, with 32 MiB per minute per session. The random payload avoids an apparent speed gain from Zstandard. Run the test explicitly with `client.SpeedTest(ctx)` or `RpcClient.speedTest()`. This measures application throughput through the active channel. There is no public service registration.

Go deduplicates concurrent measurements with `singleflight`, and TypeScript uses `p-memoize` with `cache: false`. Concurrent callers share a single transfer. A caller can cancel its own wait while others continue. The measurement times out after 45 seconds or when the session closes. Completed samples are not cached. A new session runs its own measurement.

The server can initiate probes through `server.Session.SpeedTest(ctx)`. Go and TypeScript clients handle library controls without application callbacks. The server result reports `ToClientMbps` and `FromClientMbps`. Probes send 4 MiB in each direction. Concurrent callers for the same target session share a measurement. The server reserves up to 32 MiB per minute for complete outgoing probes. Route changes invalidate measurements in progress.

`_seagull.control.speedtest.run` takes `{EndpointID}` and returns a server measurement for that online endpoint. It requires `SpeedTest.Run` because it generates traffic on another session. Use `client.ServerSpeedTest(ctx, endpointID)` in Go or `client.serverSpeedTest(endpointID, options)` in TypeScript. Ordinary application calls cannot invoke the reserved control name. The result describes both directions for the selected session.

Upgrade servers, clients, and workers together. The current private method names and batch name use Seagull labels. Previous labels do not form a supported compatibility path. Applications define and version their own RPC contracts.

### Isolated Go and Chrome client benchmarks

`cd ../seagull-rpc-ts && npm run bench:clients` measures production client components locally without HTTP, an RPC server, or network traffic. It covers copying, MessagePack, compression, AES-GCM, framing, and the full encode, seal, open, and decode cycle. The benchmark complements transport diagnostics. See the [TypeScript README](https://github.com/seagull-rpc/seagull-rpc-ts/blob/main/README.md) for parameters, units, differences between Go and the browser, and report format.
