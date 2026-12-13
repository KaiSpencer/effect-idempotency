# effect-idempotency

## 0.2.0

### Minor Changes

- [#25](https://github.com/KaiSpencer/effect-idempotency/pull/25) [`8cadedb`](https://github.com/KaiSpencer/effect-idempotency/commit/8cadedb229cc7d735d3b26e9d8c724614aa5ede7) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add per-endpoint options. An endpoint or a group now sets any setting of `Idempotency.layer` for itself with an annotation, as it already could with `Idempotency.FingerprintBody`. For each setting the endpoint's annotation wins, then its group's, then the layer's option, then the default. Defaults are unchanged.
  
  - `Idempotency.RequireKey`: set to `false`, a request without an `Idempotency-Key` runs the handler as if the middleware were not there. A header that is not a valid key is still refused with `400`. Declare the header with `Schema.optional(IdempotencyKey.FromHeader)` too, so OpenAPI and generated clients treat it as optional.
  - `Idempotency.Retention`, `Idempotency.LockExpiry` and `Idempotency.MaxStoredBytes`. A retention of zero stores nothing: a concurrent duplicate is still refused with `409`, and a later retry runs the handler again.
  - `Idempotency.FingerprintHeaders`: request headers whose values are part of the fingerprint. The values are hashed with SHA-256, with the request's scope and key, before they reach the store. Without any, fingerprints are as before.
  - `Idempotency.StoreStatus`: which statuses of a response the handler returns are stored, below 400 by default. A status of 500 or above, the 413, 415 and 426 that `HttpApi` answers itself, and 408, 409, 425 and 429 are never stored, and neither is a response of 400 or above without a body. A predicate that throws stores nothing and releases the key.
  - `Idempotency.UnstorableResponse`, for the `unstorableResponse` option. A status `StoreStatus` refuses, and every response under a retention of zero, releases its key whatever it says.
  
  `IdempotencyMetrics` counts a request without a key where it is optional as `skipped`, and a status below 400 that `StoreStatus` refuses, or a response under a retention of zero, as `not_stored`. These are new members of `IdempotencyMetrics.RequestOutcome` and `ResponseOutcome`, which breaks an exhaustive `switch` over either, hence a minor version.
  
  `Idempotency.layer` takes the matching new options `requireKey`, `fingerprintBody`, `fingerprintHeaders` and `storeStatus`. When a value cannot be used, such as a duration that does not parse or a header name that is not a token, the layer fails to build, and an annotation that cannot be used fails the layer of its endpoint's group, so the server does not start.

- [#22](https://github.com/KaiSpencer/effect-idempotency/pull/22) [`34293e7`](https://github.com/KaiSpencer/effect-idempotency/commit/34293e7d1779c18d07f5a38a1ab064eb09cdc911) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add `unstorableResponse: "retain"`, an option of `Idempotency.layer` that keeps the key of a request that succeeded with a response the middleware does not store: one over `maxStoredBytes`, or whose body is a file or form data. A retry is answered `410` with the new `IdempotencyKeyResponseUnavailable` problem for the `retention`, after the `422` and `409` checks, and the handler does not run again. A streamed response is read to the end first, and its key is kept only if the stream ends.
  
  The default, `"release"`, is unchanged. The record is a `StoredResponse` with an optional `notStored` field, so stores need no migration. Its other fields are the `410` problem, so an earlier version, or a store that drops the field, replays that problem and never an empty success.
  
  `IdempotencyKeyResponseUnavailable` joins `Idempotency.errors`, so every endpoint with the middleware documents a `410` in OpenAPI and a typed client has one more error to handle. A middleware declared by hand with the four errors of before must add it to be provided by `Idempotency.layer`.

### Patch Changes

- [#23](https://github.com/KaiSpencer/effect-idempotency/pull/23) [`1d32fdd`](https://github.com/KaiSpencer/effect-idempotency/commit/1d32fdd3de1e6635055dfb1b069739a56a7656b4) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add `IdempotencyClient`, the client side. `IdempotencyClient.run` makes one key per operation, passes it to the call, and retries the call with the same key, on a bounded backoff, when the server answers `IdempotencyKeyInProgress` or the connection fails before the answer arrives. `IdempotencyClient.layer` provides the client half of an idempotency middleware: a call is retried only when its request went through it with the operation's key, and its body is empty or bytes, so an endpoint without the middleware, a stream, form data, and every other error, `422` and an endpoint's own `409` included, are returned on the first attempt. Pass `key` to resume an operation with a key kept from before, and make one with `IdempotencyClient.makeKey`.

- [#21](https://github.com/KaiSpencer/effect-idempotency/pull/21) [`b39c790`](https://github.com/KaiSpencer/effect-idempotency/commit/b39c7902d0b214edd55ed01e957d53fe730457d5) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Record metrics and spans. The middleware counts each request by what it did with it (claimed, replayed, in progress, mismatch, missing or invalid key, store error), each response of a handler that ran by whether it was stored and why not (an error status, an unstorable body, over `maxStoredBytes`, a stream that failed or was abandoned, a store error), and each request that held its key longer than `lockExpiry`. Each store call is timed and runs in a span of its own, and the request's span gets the outcome. The new `IdempotencyMetrics` module exports the metrics. No key, scope, path or body is ever recorded.

- [#26](https://github.com/KaiSpencer/effect-idempotency/pull/26) [`1fe7ef3`](https://github.com/KaiSpencer/effect-idempotency/commit/1fe7ef357e28f69d3b44691c39cd3481f3dc05ce) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add a Redis store and MySQL support in the SQL store.
  
  `IdempotencyStore.layerRedis` keeps the keys in Redis, through the `Redis` service of `effect/persistence` the application provides, such as `BunRedis.layer` or `NodeRedis.layer`. Each key is one hash, changed only by Lua scripts, so a claim is atomic. Expiry is decided by Effect's `Clock`, as in the other stores; Redis removes a response when its retention is over and an abandoned claim a day after its lock expired, so nothing sweeps. Redis must run with `maxmemory-policy noeviction`.
  
  `IdempotencyStore.layerSql` now also supports MySQL 8.0 or later (tested on 8.4), through `@effect/sql-mysql2`. Its rows are keyed by the SHA-256 of the scope and the key, so keys that MySQL's collations would compare as equal, by case, trailing spaces or Unicode normalization, stay apart. A claim is an upsert and a locking read in one transaction. A claim, completion or release that InnoDB ends as the loser of a deadlock, which it can be against the sweep, is tried again, except inside the application's own transaction.
  
  `Idempotency.layerTransactional` runs on MySQL too. If MySQL ended the handler's transaction, after a deadlock or a statement that defines a table, the response is not stored and the request dies, so a retry runs the handler again.
  
  Neither adds a dependency: the application provides the Redis or MySQL client.

- [#24](https://github.com/KaiSpencer/effect-idempotency/pull/24) [`6a5a16c`](https://github.com/KaiSpencer/effect-idempotency/commit/6a5a16c21bd6aeda5bf8dd0f489ee8d997d76486) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add `Idempotency.layerTransactional`, an opt-in mode that runs the handler in a transaction of the application's `SqlClient` and stores its response in that same transaction, on PostgreSQL or SQLite. The handler's database writes and the stored response commit together, or roll back together when the handler fails, its response cannot be stored, or another request has taken the key.
  
  `IdempotencyMetrics.responses` gains the outcome `rolled_back`, which only the transactional mode counts: a response that was to be stored but did not commit, because another request had taken the key, or the response could not be written, or the transaction could not begin or commit.

## 0.1.0

### Minor Changes

- [#12](https://github.com/KaiSpencer/effect-idempotency/pull/12) [`5381f7f`](https://github.com/KaiSpencer/effect-idempotency/commit/5381f7f636551a3bd1977fb53580f55b38efd18a) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Support streamed bodies ([#3](https://github.com/KaiSpencer/effect-idempotency/issues/3)).
  
  A streamed response is now stored once the stream has ended, and replayed to every retry. Until it ends a retry gets `409`. A client that leaves part way does not stop the stream: the middleware reads it to the end and stores it for the retry. A stream that fails releases the key. Before, a streamed response was sent but not stored, and its key released.
  
  An endpoint whose payload is a `Stream` (`HttpApiSchema.StreamUint8Array`, `HttpApiSchema.StreamNdjson`) or multipart (`HttpApiSchema.asMultipart`, `HttpApiSchema.asMultipartStream`) now works behind the middleware. The middleware reads the body whole to fingerprint it, and the handler reads it from memory. Before, the handler found the body already read. `HttpIncomingMessage.MaxBodySize` bounds the body, and a larger one is answered `413` before the key is claimed.
  
  Add `Idempotency.FingerprintBody`, an endpoint annotation. Set to `false`, the middleware leaves the body for the handler to stream, and compares the `Content-Digest` and `Repr-Digest` headers (RFC 9530) in its place.
  
  Add the `maxStoredBytes` option, 1 MiB by default: a larger response is sent whole but not stored, and its key is released. Before, a response in memory was stored whatever its size. Raise the limit for an endpoint whose responses are larger.

## 0.0.2

### Patch Changes

- [#11](https://github.com/KaiSpencer/effect-idempotency/pull/11) [`b3f249e`](https://github.com/KaiSpencer/effect-idempotency/commit/b3f249e0d87bdb90d16b85ccbf3dd7500817c219) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - The guide moves to the documentation site, https://effect-idempotency.vercel.app, which the package's `homepage` now names. It has a page per module, and serves its pages as Markdown and through an MCP server for coding agents. The README keeps an introduction, a short example, and the sections on the four errors that each problem's `type` links to.

- [#6](https://github.com/KaiSpencer/effect-idempotency/pull/6) [`f6ab762`](https://github.com/KaiSpencer/effect-idempotency/commit/f6ab7625ba6a4f02175a76101201b55a95a47b30) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add the server middleware. `Idempotency.Service` declares an `HttpApiMiddleware` with the idempotency errors, and `Idempotency.layer` provides it with a scope, a retention and a lock expiry. A retry with the same key and the same request gets the first response, with `Idempotent-Replayed: true`, if its status was below 400 and it is within the retention (24 hours by default). A response whose body is a stream or a file is sent but not stored, so a retry runs the handler again. A different request with the key gets `422`. A retry while the first request runs gets `409` until the lock expiry (5 minutes by default); after it, the retry runs the handler alongside the first request.
  
  Add `IdempotencyStore`, the service a store implements, `IdempotencyStore.layerMemory`, and the `StoredResponse` and `Fingerprint` schemas a store handles.
  
  Add `IdempotencyError`: `IdempotencyKeyMissing`, `IdempotencyKeyInvalid`, `IdempotencyKeyMismatch` and `IdempotencyKeyInProgress`, each an `application/problem+json` problem.
  
  Add `IdempotencyKey.IdempotencyKey`, a branded schema for a checked key, and `IdempotencyKey.FromHeader`, a codec between the key and its header value, for the `headers` of an endpoint. `IdempotencyKey.parse` now returns the branded key and rejects a key longer than 255 characters.

- [#8](https://github.com/KaiSpencer/effect-idempotency/pull/8) [`901354f`](https://github.com/KaiSpencer/effect-idempotency/commit/901354f76fe61f82ca86f3e138ce6eb9fab01295) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add `IdempotencyStore.layerSql`, a store in PostgreSQL or SQLite through the `SqlClient` the application already provides. Servers that share the database share the keys, and a stored response survives a restart.
  
  The layer creates its table, `effect_idempotency` unless `layerSql({ table })` names another, and an index. A key is claimed with one statement, so no transaction is needed and two servers cannot both get a key. For as long as the layer is built it deletes, every five minutes, the responses past their retention and the claims whose lock has been expired for 24 hours, which is what a dead process leaves behind.
  
  A claim whose response is past its retention can no longer store a response, in either store. Before, the memory store would store it again if it had not yet removed the old one.

## 0.0.1

### Patch Changes

- [`586f5d4`](https://github.com/KaiSpencer/effect-idempotency/commit/586f5d4c70d5c0a01f95602233aca7962fec6113) Thanks [@KaiSpencer](https://github.com/KaiSpencer)! - Add `IdempotencyKey.parse`, which reads the key from an `Idempotency-Key` header value, quoted or bare.
