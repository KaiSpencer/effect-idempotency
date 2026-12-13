# effect-idempotency

`Idempotency-Key` handling for [Effect](https://effect.website)'s `HttpApi`: a
server middleware that makes a retried request return the first response, and
a client that sends the same key on every retry.

> **Status: in development.** Version 0.1.0 has the server middleware, a store
> in memory and a store in PostgreSQL or SQLite. The client
> (`IdempotencyClient`), the Redis store, MySQL in the SQL store and the
> transactional mode are in this repository, but in no published version: on
> 0.1.0, send the key by hand.

**[Read the documentation](https://effect-idempotency.vercel.app)**

## Why

A client that times out on `POST /payments` cannot tell whether the payment
happened. If it retries, it may pay twice. An idempotency key fixes that: the
client sends one key per operation, and the server runs the operation once per
key and replays the stored response to every retry.

Effect has no HTTP idempotency support today. The generic TypeScript
middlewares are built for Express or Hono handlers and know nothing of typed
errors, layers, `SqlClient` transactions, or the generated `HttpApiClient`.

## Usage

Declare a middleware class next to the API and add it to the endpoints that
must not run twice:

```ts
class PaymentIdempotency extends Idempotency.Service<
  PaymentIdempotency,
  { requires: CurrentUser }
>()("app/PaymentIdempotency") {}

const Payments = HttpApiGroup.make("payments")
  .add(
    HttpApiEndpoint.post("create", "/payments", {
      headers: Schema.Struct({ "idempotency-key": IdempotencyKey.FromHeader }),
      payload: Schema.Struct({ amount: Schema.Number }),
      success: Payment,
    }),
  )
  .middleware(PaymentIdempotency)
  // Added after, so it runs first and the user is known.
  .middleware(Authentication);
```

On the server, provide the middleware with a scope and a store:

```ts
const PaymentIdempotencyLive = Idempotency.layer(PaymentIdempotency, {
  scope: Effect.map(CurrentUser, (user) => user.id),
}).pipe(Layer.provide(IdempotencyStore.layerMemory));
```

A retry with the same key and the same request now gets the first response
back, with `Idempotent-Replayed: true`.

On the client, `IdempotencyClient.run` makes one key for the operation and
sends it again on every retry. It retries `IdempotencyKeyInProgress` (`409`)
and a lost answer with backoff, and only on an endpoint the middleware
protects:

```ts
const pay = Effect.gen(function* () {
  const client = yield* HttpApiClient.make(Api);
  return yield* IdempotencyClient.run((key) =>
    client.payments.create({
      headers: { "idempotency-key": key },
      payload: { amount: 5 },
    }),
  );
  // The client half of the middleware, where the client is made.
}).pipe(Effect.provide(IdempotencyClient.layer(PaymentIdempotency)));
```

[Getting started](https://effect-idempotency.vercel.app/getting-started) has
the whole program: the API, the server and a client that retries.
[Retrying from a client](https://effect-idempotency.vercel.app/client) says
what is retried and what is not.

## Streams and uploads

- **Streamed responses** are sent as they are read and stored once the stream
  has ended. A retry gets `409` until then. If the client leaves part way, the
  middleware reads the stream to the end and stores it for the retry, unless
  the stream goes over `maxStoredBytes` or outlasts `lockExpiry`: then it
  stops reading and releases the key. If the stream fails, the key is
  released. In each of these cases a retry runs the handler again, and its
  side effects with it.
- **Stream and multipart payloads** are read whole before the handler runs,
  so that the body is part of what makes two requests the same, and the
  handler reads them from memory. Annotate an endpoint with
  `Idempotency.FingerprintBody` set to `false` to stream its body to the
  handler instead: the fingerprint then compares the `Content-Digest` and
  `Repr-Digest` headers in its place.
- **The size limit**, `maxStoredBytes`, is 1 MiB by default. A larger
  response is sent whole but not stored, and its key is released, so a retry
  runs the handler again.
- **Keeping the key instead**: with `unstorableResponse: "retain"`, a request
  that succeeded with a response too large to store, or with a file or form
  data body, keeps its key for the retention. A retry gets `410` and the
  handler does not run again.

[Streams and uploads](https://effect-idempotency.vercel.app/behaviour/streams)
has the details.

## Per-endpoint options

The options of `Idempotency.layer` are defaults. An endpoint or a group
replaces any of them with an annotation: `RequireKey` (an optional key),
`Retention`, `LockExpiry`, `MaxStoredBytes`, `FingerprintBody`,
`FingerprintHeaders` (headers whose hashed values join the fingerprint),
`StoreStatus` (which statuses are stored) and `UnstorableResponse`. The endpoint's annotation wins,
then the group's, then the layer's option.

```ts
HttpApiEndpoint.post("create", "/payments", { ... })
  .middleware(PaymentIdempotency)
  .annotate(Idempotency.Retention, "7 days")
  .annotate(Idempotency.FingerprintHeaders, ["api-version"]);
```

[Per-endpoint options](https://effect-idempotency.vercel.app/behaviour/endpoint-options)
has the details.

## Documentation

- [Getting started](https://effect-idempotency.vercel.app/getting-started):
  add a key to one endpoint.
- [Behaviour](https://effect-idempotency.vercel.app/behaviour/requests): how
  each request is answered, what is stored, and what happens when a client or
  a process goes away.
- [Stores](https://effect-idempotency.vercel.app/stores): memory,
  PostgreSQL, MySQL or SQLite, Redis, or a store of your own.
- [Transactional mode](https://effect-idempotency.vercel.app/stores/transactions):
  commit a handler's database writes and its stored response together.
- [Metrics and tracing](https://effect-idempotency.vercel.app/behaviour/observability):
  replays, conflicts, unstored responses and store latency, as Effect metrics
  and spans.
- [Retrying from a client](https://effect-idempotency.vercel.app/client): one
  key per operation, and which failures are retried.
- [Reference](https://effect-idempotency.vercel.app/reference/idempotency):
  every export.
- [Roadmap](https://effect-idempotency.vercel.app/roadmap): what comes next.

The site is written for coding agents too: it serves
[`llms.txt`](https://effect-idempotency.vercel.app/llms.txt), every page as
Markdown, and an MCP server. See
[AI agents](https://effect-idempotency.vercel.app/agents).

## Errors

Errors are `application/problem+json` ([RFC 9457](https://www.rfc-editor.org/rfc/rfc9457)).
Each is a schema in `IdempotencyError`, so it appears in OpenAPI and in a
generated client's error channel. The `type` of each problem is the link to
its heading below, so these headings do not change.
[Errors](https://effect-idempotency.vercel.app/errors) says how to fix each.

### Idempotency key missing

`400`, `IdempotencyKeyMissing`. The request has no `Idempotency-Key` header.

### Idempotency key invalid

`400`, `IdempotencyKeyInvalid`. The header is empty, longer than 255
characters, outside printable ASCII, or a quoted string that is not well
formed.

### Idempotency key mismatch

`422`, `IdempotencyKeyMismatch`. The key was first used with a different
request. Send a new key for a new request.

### Idempotency key in progress

`409`, `IdempotencyKeyInProgress`. The first request with this key is still
running. Retry after a short wait. `IdempotencyClient.run` does.

### Idempotency key response unavailable

`410`, `IdempotencyKeyResponseUnavailable`. The first request with this key
succeeded, but its response was not stored, so it cannot be sent again, and
the handler does not run again. Only a middleware with
`unstorableResponse: "retain"` answers it. Do not retry with this key.

## Development

See [CONTRIBUTING.md](./CONTRIBUTING.md).

## License

MIT
