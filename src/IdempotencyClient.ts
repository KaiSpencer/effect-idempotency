/**
 * The client side: one key per operation, kept across every retry.
 *
 * {@link run} makes the key, passes it to the call, and retries the call with
 * the same key while the server says the first request is still running, or
 * when the connection failed before an answer came back. {@link layer}
 * provides the client half of an idempotency middleware, which is what lets
 * `run` tell a protected call from any other:
 *
 * ```ts
 * const pay = Effect.gen(function* () {
 *   const client = yield* HttpApiClient.make(Api)
 *   return yield* IdempotencyClient.run((key) =>
 *     client.payments.create({
 *       headers: { "idempotency-key": key },
 *       payload: { amount: 5 },
 *     }),
 *   )
 * }).pipe(Effect.provide(IdempotencyClient.layer(PaymentIdempotency)))
 * ```
 *
 * @module
 */
import type { Layer } from "effect";
import {
  Context,
  Effect,
  Option,
  Predicate,
  Ref,
  Schedule,
  Schema,
} from "effect";
import { SecureRandom } from "effect/crypto";
import { HttpClientError, HttpClientRequest } from "effect/http";
import { HttpApiMiddleware } from "effect/http-api";
import type { Errors } from "./Idempotency.ts";
import * as IdempotencyKey from "./IdempotencyKey.ts";

/**
 * The operation a call belongs to, for the client middleware to read. `sent`
 * is the request the middleware let through in the current attempt: `run`
 * clears it before each attempt, so after a failure it says what that attempt
 * sent, if it reached a protected endpoint at all.
 */
class Operation extends Context.Service<
  Operation,
  {
    readonly key: IdempotencyKey.IdempotencyKey;
    readonly sent: Ref.Ref<Option.Option<HttpClientRequest.HttpClientRequest>>;
  }
>()("effect-idempotency/IdempotencyClient/Operation") {}

const encodeHeader = Schema.encodeSync(IdempotencyKey.FromHeader);

const uuid = SecureRandom.SecureRandom.use((random) => random.uuidV4());

/**
 * Makes a new key: a random UUID, from the `SecureRandom` service when one is
 * provided and from Web Crypto otherwise.
 *
 * {@link run} calls it once per operation. Call it yourself to keep the key
 * before the first attempt, such as next to an order in a database, so that a
 * process that restarts can pass it to `run` again and resume the operation
 * instead of starting another.
 */
export const makeKey: Effect.Effect<IdempotencyKey.IdempotencyKey> =
  Effect.serviceOption(SecureRandom.SecureRandom).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () => Effect.provide(uuid, SecureRandom.layerWebCrypto),
        onSome: (random) => random.uuidV4(),
      }),
    ),
    Effect.map((uuid) => IdempotencyKey.IdempotencyKey.make(uuid)),
  );

/**
 * The retry schedule of {@link run} by default: exponential backoff from 100
 * milliseconds, with jitter, at most 5 retries. The last waits about 1.6
 * seconds, and all of them together about 3.
 */
export const defaultSchedule: Schedule.Schedule<unknown> = Schedule.exponential(
  "100 millis",
).pipe(Schedule.jittered, Schedule.upTo({ times: 5 }));

/** The options of {@link run}. */
export interface Options {
  /**
   * The key of the operation. Leave it out for a new operation, and `run`
   * makes one with {@link makeKey}. Pass a key kept from before to resume
   * that operation: the server replays its response if it succeeded.
   */
  readonly key?: IdempotencyKey.IdempotencyKey | undefined;
  /**
   * When to retry, and how many times. Defaults to {@link defaultSchedule}.
   * It decides the delays only: which failures are retried is fixed.
   */
  readonly schedule?: Schedule.Schedule<unknown> | undefined;
}

/**
 * Whether an attempt that failed with `error` can be sent again with its key.
 *
 * Only a request that went through an idempotency middleware's client half,
 * with the operation's key, and with a body that can be sent again, is
 * retried, and only after one of two failures: the server answered
 * `IdempotencyKeyInProgress`, or the connection failed before an answer came.
 * Every other error is the server's answer, which a retry would only repeat,
 * or a failure that sending again would not fix.
 */
const isRetriable = (
  error: unknown,
  key: IdempotencyKey.IdempotencyKey,
  sent: Option.Option<HttpClientRequest.HttpClientRequest>,
): boolean =>
  (Predicate.isTagged(error, "IdempotencyKeyInProgress") ||
    (HttpClientError.isHttpClientError(error) &&
      error.reason._tag === "TransportError")) &&
  Option.exists(
    sent,
    (request) => isReplayable(request) && sentKey(request) === key,
  );

const sentKey = (
  request: HttpClientRequest.HttpClientRequest,
): IdempotencyKey.IdempotencyKey | undefined => {
  const header = request.headers[IdempotencyKey.headerName];
  return header === undefined ? undefined : IdempotencyKey.parse(header);
};

/**
 * Whether the body is the same bytes when it is sent again. A stream may have
 * been read already, and a raw body may be one. Form data is sent with a new
 * multipart boundary each time, so its bytes differ, and the server would
 * take the retry for a different request.
 */
const isReplayable = (request: HttpClientRequest.HttpClientRequest): boolean =>
  request.body._tag === "Empty" || request.body._tag === "Uint8Array";

/**
 * Runs one idempotent operation: makes its key, passes it to `call`, and
 * retries `call` with the same key when that is safe.
 *
 * `call` sends the request with the key it is given, through a typed client
 * built with {@link layer}. It runs again for each retry, so it must not make
 * a key of its own: a new key would be a new operation, and could charge
 * twice.
 *
 * A failed attempt is retried, on `options.schedule`, when all of these hold:
 *
 * - It failed with `IdempotencyKeyInProgress`, or with an `HttpClientError`
 *   whose reason is a `TransportError`: the connection failed or timed out,
 *   and the server may have run the request without the answer arriving.
 * - Its request went through the client half of an idempotency middleware,
 *   provided with {@link layer}, so the endpoint is one the server protects.
 * - The request carried the operation's key.
 * - Its body is the same bytes each time: it is empty, or bytes such as
 *   JSON. A stream may be read once, and form data gets a new multipart
 *   boundary per attempt. To retry an upload, encode it to bytes once,
 *   outside `call`, and send those.
 *
 * Every other failure is returned as it is, with the type the endpoint
 * declares: `IdempotencyKeyMismatch`, an endpoint's own errors, other status
 * codes and other `HttpClientError`s alike. When the retries run out, the
 * last failure is returned.
 *
 * Make one call per `run`. Two calls in one `run` share its key, which the
 * server answers with `IdempotencyKeyMismatch` for the second.
 */
export const run: <A, E, R>(
  call: (key: IdempotencyKey.IdempotencyKey) => Effect.Effect<A, E, R>,
  options?: Options,
) => Effect.Effect<A, E, R> = Effect.fnUntraced(function* <A, E, R>(
  call: (key: IdempotencyKey.IdempotencyKey) => Effect.Effect<A, E, R>,
  options?: Options,
) {
  const key = options?.key ?? (yield* makeKey);
  const sent = yield* Ref.make(
    Option.none<HttpClientRequest.HttpClientRequest>(),
  );
  const attempt = Effect.andThen(Ref.set(sent, Option.none()), () => call(key));
  return yield* attempt.pipe(
    Effect.retry({
      schedule: options?.schedule ?? defaultSchedule,
      while: (error) =>
        Effect.map(Ref.get(sent), (request) =>
          isRetriable(error, key, request),
        ),
    }),
    Effect.provideService(Operation, { key, sent }),
  );
});

/**
 * Provides the client half of an idempotency middleware declared with
 * `Idempotency.Service`. Provide it where the typed client is made.
 *
 * Inside {@link run}, it records the request each attempt sends, which is how
 * `run` knows the call reached a protected endpoint with its key and a body
 * it can send again. An endpoint that does not declare the
 * `Idempotency-Key` header gets the operation's key from it. Outside `run`,
 * it lets the request through as it is: it never makes a key, because a key
 * made per request is a new key on every retry.
 */
export const layer = <Id extends HttpApiMiddleware.AnyId, Requires>(
  service: Context.Key<
    Id,
    HttpApiMiddleware.HttpApiMiddleware<never, Errors, Requires>
  >,
): Layer.Layer<HttpApiMiddleware.ForClient<Id>> =>
  HttpApiMiddleware.layerClient(service, ({ request, next }) =>
    Effect.flatMap(Effect.serviceOption(Operation), (operation) => {
      if (Option.isNone(operation)) return next(request);
      const { key, sent } = operation.value;
      const keyed =
        request.headers[IdempotencyKey.headerName] === undefined
          ? HttpClientRequest.setHeader(
              request,
              IdempotencyKey.headerName,
              encodeHeader(key),
            )
          : request;
      return Effect.andThen(Ref.set(sent, Option.some(keyed)), next(keyed));
    }),
  );
