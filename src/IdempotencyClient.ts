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
import {
  Context,
  Effect,
  type Layer,
  Option,
  Ref,
  Schedule,
  Schema,
} from "effect";
import { SecureRandom } from "effect/crypto";
import { type HttpClientError, HttpClientRequest } from "effect/http";
import { HttpApiMiddleware } from "effect/http-api";
import type { Errors } from "./Idempotency.ts";
import { IdempotencyKeyInProgress } from "./IdempotencyError.ts";
import * as IdempotencyKey from "./IdempotencyKey.ts";

/**
 * How the last protected request of an attempt failed, as the client half of
 * the middleware saw it: the request it sent, and either the `TransportError`
 * itself or `"in-progress"` for a `409` answer.
 */
interface Failure {
  readonly request: HttpClientRequest.HttpClientRequest;
  readonly failure: HttpClientError.HttpClientError | "in-progress";
}

/**
 * The operation a call belongs to, for the client middleware to read.
 * `failed` is set by the middleware when a protected request fails in a way a
 * retry may fix, and cleared when the next protected request starts. `run`
 * clears it before each attempt, and retries only the very failure it holds,
 * so a failure of any other request is never taken for it.
 */
class Operation extends Context.Service<
  Operation,
  {
    readonly key: IdempotencyKey.IdempotencyKey;
    readonly failed: Ref.Ref<Option.Option<Failure>>;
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
 * Only a failure the middleware's client half saw on a protected request is
 * retried: the server answered `IdempotencyKeyInProgress`, or that very
 * request failed with a `TransportError`. The request must also have carried
 * the operation's key, with a body that is the same bytes when sent again.
 * Every other error is the server's answer, which a retry would only repeat,
 * a failure that sending again would not fix, or the failure of a request the
 * server does not protect.
 */
const isRetriable = (
  error: unknown,
  key: IdempotencyKey.IdempotencyKey,
  failed: Option.Option<Failure>,
): boolean =>
  Option.exists(
    failed,
    ({ request, failure }) =>
      (failure === "in-progress"
        ? error instanceof IdempotencyKeyInProgress
        : error === failure) &&
      isReplayable(request) &&
      sentKey(request) === key,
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
 * - It failed with `IdempotencyKeyInProgress`, or with the `HttpClientError`
 *   of the protected request itself, whose reason is a `TransportError`: the
 *   connection failed or timed out, and the server may have run the request
 *   without the answer arriving.
 * - That request went through the client half of an idempotency middleware,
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
 * Make one call per `run`, and nothing else. A retry runs all of `call`
 * again, so another request in it, before the protected one or beside it, is
 * sent again too. Two protected calls in one `run` share its key, which the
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
  const failed = yield* Ref.make(Option.none<Failure>());
  const attempt = Effect.andThen(Ref.set(failed, Option.none()), () =>
    call(key),
  );
  return yield* attempt.pipe(
    Effect.retry({
      schedule: options?.schedule ?? defaultSchedule,
      while: (error) =>
        Effect.map(Ref.get(failed), (failure) =>
          isRetriable(error, key, failure),
        ),
    }),
    Effect.provideService(Operation, { key, failed }),
  );
});

/**
 * Provides the client half of an idempotency middleware declared with
 * `Idempotency.Service`. Provide it where the typed client is made.
 *
 * Inside {@link run}, it records how a protected request failed, with the
 * request it sent, which is how `run` knows a failure came from a protected
 * endpoint, with its key and a body it can send again. An endpoint that does
 * not declare the `Idempotency-Key` header gets the operation's key from it.
 * Outside `run`,
 * it lets the request through as it is: it never makes a key, because a key
 * made per request is a new key on every retry.
 *
 * Pass it only a middleware declared with `Idempotency.Service`: given any
 * other, `run` would take the endpoints it is on for protected ones.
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
      const { key, failed } = operation.value;
      const keyed =
        request.headers[IdempotencyKey.headerName] === undefined
          ? HttpClientRequest.setHeader(
              request,
              IdempotencyKey.headerName,
              encodeHeader(key),
            )
          : request;
      const record = (failure: Failure["failure"]) =>
        Ref.set(failed, Option.some({ request: keyed, failure }));
      return Ref.set(failed, Option.none()).pipe(
        Effect.andThen(next(keyed)),
        Effect.tap((response) =>
          response.status === 409 ? record("in-progress") : Effect.void,
        ),
        Effect.tapError((error) =>
          error.reason._tag === "TransportError" ? record(error) : Effect.void,
        ),
      );
    }),
  );
