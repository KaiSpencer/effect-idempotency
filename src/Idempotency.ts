/**
 * The server middleware.
 *
 * Declare a middleware class with {@link Service}, attach it to the endpoints
 * that need it, and provide it with {@link layer}:
 *
 * ```ts
 * class PaymentIdempotency extends Idempotency.Service<
 *   PaymentIdempotency,
 *   { requires: CurrentUser }
 * >()("app/PaymentIdempotency") {}
 *
 * const create = HttpApiEndpoint.post("create", "/payments", { ... })
 *   .middleware(PaymentIdempotency)
 *
 * const PaymentIdempotencyLive = Idempotency.layer(PaymentIdempotency, {
 *   scope: Effect.map(CurrentUser, (user) => user.id),
 * }).pipe(Layer.provide(IdempotencyStore.layerMemory))
 * ```
 *
 * @module
 */
import type { Exit } from "effect";
import {
  type ByteSize,
  Clock,
  Context,
  Duration,
  Effect,
  FiberSet,
  Layer,
  Result,
  Scope,
  Semaphore,
} from "effect";
import { Digest, SecureRandom } from "effect/crypto";
import {
  HttpEffect,
  type HttpRouter,
  HttpServerRequest,
  HttpServerRespondable,
  HttpServerResponse,
} from "effect/http";
import { HttpApiMiddleware } from "effect/http-api";
import type { SqlClient } from "effect/sql";
import {
  IdempotencyKeyInProgress,
  IdempotencyKeyInvalid,
  IdempotencyKeyMismatch,
  IdempotencyKeyMissing,
  IdempotencyKeyResponseUnavailable,
} from "./IdempotencyError.ts";
import * as IdempotencyKey from "./IdempotencyKey.ts";
import type * as IdempotencyMetrics from "./IdempotencyMetrics.ts";
import { IdempotencyStore, type SqlOptions } from "./IdempotencyStore.ts";
import * as BufferedRequest from "./internal/bufferedRequest.ts";
import * as EndpointOptions from "./internal/endpointOptions.ts";
import * as Execution from "./internal/execution.ts";
import * as Fingerprint from "./internal/fingerprint.ts";
import * as StoredResponse from "./internal/storedResponse.ts";
import * as StreamedResponse from "./internal/streamedResponse.ts";
import * as Telemetry from "./internal/telemetry.ts";
import * as Transactional from "./internal/transactional.ts";

/** The errors every idempotency middleware declares. */
export const errors = [
  IdempotencyKeyMissing,
  IdempotencyKeyInvalid,
  IdempotencyKeyMismatch,
  IdempotencyKeyInProgress,
  IdempotencyKeyResponseUnavailable,
] as const;

/** The type of {@link errors}. */
export type Errors = typeof errors;

/**
 * Whether `response` is `returned` with its headers or cookies changed, which
 * is all a change registered for later is expected to do. Anything else is
 * another response and must not be stored in its place.
 */
const isChanged = (
  response: HttpServerResponse.HttpServerResponse,
  returned: HttpServerResponse.HttpServerResponse,
): boolean =>
  response !== returned &&
  response.status === returned.status &&
  response.body === returned.body;

/** The response outcome of a stream the middleware did not keep. */
const discarded: Record<
  StreamedResponse.DiscardReason,
  IdempotencyMetrics.ResponseOutcome
> = {
  failed: "stream_failed",
  overLimit: "over_limit",
  abandoned: "stream_abandoned",
};

/** The header a replayed response carries, with the value `true`. */
export const replayedHeader = "idempotent-replayed";

/**
 * An endpoint annotation: whether the body is part of what makes two requests
 * the same request. It is by default.
 *
 * With the body, the middleware reads it to the end before the handler runs,
 * and the handler reads it from memory. That holds for a `Stream` payload and
 * a multipart upload too, which therefore are not streamed from the client.
 *
 * Set it to `false` on an endpoint, or a group, whose body should reach the
 * handler as it arrives, such as a large upload. The middleware does not read
 * the body then, and a key reused with another body is not detected unless
 * the client sends a `Content-Digest` or `Repr-Digest` header (RFC 9530):
 * the fingerprint is the method, the path, the query string and those two
 * headers.
 *
 * ```ts
 * HttpApiEndpoint.post("upload", "/receipts", {
 *   payload: HttpApiSchema.StreamUint8Array(),
 *   success: Receipt,
 * })
 *   .middleware(UploadIdempotency)
 *   .annotate(Idempotency.FingerprintBody, false)
 * ```
 */
export class FingerprintBody extends Context.Service<
  FingerprintBody,
  boolean
>()("effect-idempotency/FingerprintBody") {}

/**
 * An endpoint annotation: whether a request must carry an `Idempotency-Key`.
 * It must by default.
 *
 * Set it to `false` on an endpoint, or a group, where a key is optional. A
 * request without the header then runs the handler as if the middleware were
 * not there: nothing is claimed, stored or replayed. A request with a header
 * that is not a valid key is still refused with `IdempotencyKeyInvalid`, and
 * one with a valid key is handled as usual.
 *
 * Declare the header optional in the endpoint's `headers` too, with
 * `Schema.optional(IdempotencyKey.FromHeader)`. That marks it optional in the
 * OpenAPI document and in a generated client; a required header would be
 * refused by `HttpApi` before the handler runs.
 *
 * ```ts
 * HttpApiEndpoint.post("comment", "/comments", {
 *   headers: Schema.Struct({
 *     "idempotency-key": Schema.optional(IdempotencyKey.FromHeader),
 *   }),
 *   payload: Comment,
 * })
 *   .middleware(CommentIdempotency)
 *   .annotate(Idempotency.RequireKey, false)
 * ```
 */
export class RequireKey extends Context.Service<RequireKey, boolean>()(
  "effect-idempotency/RequireKey",
) {}

/**
 * An endpoint annotation: how long a stored response is replayed, in place of
 * the `retention` of {@link layer}.
 *
 * Zero stores nothing: the key is held while the handler runs, so a duplicate
 * sent at the same time is refused with `IdempotencyKeyInProgress`, and is
 * released when it ends, so a later retry runs the handler again.
 * `Duration.infinity` keeps the response for good.
 */
export class Retention extends Context.Service<Retention, Duration.Input>()(
  "effect-idempotency/Retention",
) {}

/**
 * An endpoint annotation: how long a request may hold a key before another
 * request may take it, in place of the `lockExpiry` of {@link layer}. Make it
 * longer than the endpoint's slowest handler: a retry that arrives after it
 * runs the handler again, alongside the first request.
 */
export class LockExpiry extends Context.Service<LockExpiry, Duration.Input>()(
  "effect-idempotency/LockExpiry",
) {}

/**
 * An endpoint annotation: the largest response body that is stored, in place
 * of the `maxStoredBytes` of {@link layer}. Zero stores only a response
 * without a body.
 */
export class MaxStoredBytes extends Context.Service<
  MaxStoredBytes,
  ByteSize.Input
>()("effect-idempotency/MaxStoredBytes") {}

/**
 * An endpoint annotation: request headers whose values are part of what makes
 * two requests the same request, on top of the method, path, query string
 * and body. A key reused with another value in one of them is refused with
 * `IdempotencyKeyMismatch`.
 *
 * Use it for a header that changes what the handler does, such as an API
 * version or a tenant. Names are compared without case. The values are
 * hashed with SHA-256, with the request's scope and key, before they reach
 * the store, so it never holds them as they were sent; a value that can be
 * guessed, such as a version number, can still be found from its hash.
 *
 * An empty list adds none, and so clears a list the group gives.
 *
 * ```ts
 * HttpApiEndpoint.post("create", "/payments", { ... })
 *   .middleware(PaymentIdempotency)
 *   .annotate(Idempotency.FingerprintHeaders, ["api-version"])
 * ```
 */
export class FingerprintHeaders extends Context.Service<
  FingerprintHeaders,
  ReadonlyArray<string>
>()("effect-idempotency/FingerprintHeaders") {}

/**
 * An endpoint annotation: which statuses of a response the handler returns
 * are stored and replayed. By default a status below 400 is.
 *
 * It applies to a response the handler succeeds with, such as one whose
 * success schema has a `4xx` status, or an `HttpServerResponse` it returns.
 * An error the handler fails with is not a response yet when the middleware
 * sees it, so it always releases the key.
 *
 * Some statuses are never stored, whatever the predicate says: 500 and above,
 * since a retry of a server error should run the handler again; 413, 415 and
 * 426, which `HttpApi` answers itself when it refuses a request before the
 * handler; and 408, 409, 425 and 429, which ask the client to retry. Nor is
 * a response of 400 or above without a body, which cannot be told from the
 * error response Effect sends when the request fails after the handler. A
 * predicate that throws stores nothing, and the error is logged.
 *
 * Give such a success a status the middleware's errors do not use, not 400,
 * 409, 410 or 422, or a generated client decodes those errors as it.
 *
 * ```ts
 * HttpApiEndpoint.post("transfer", "/transfers", {
 *   payload: Transfer,
 *   success: [Accepted, Declined.pipe(HttpApiSchema.status(402))],
 * })
 *   .middleware(TransferIdempotency)
 *   .annotate(Idempotency.StoreStatus, (status) => status < 500)
 * ```
 */
export class StoreStatus extends Context.Service<
  StoreStatus,
  (status: number) => boolean
>()("effect-idempotency/StoreStatus") {}

/**
 * An endpoint annotation: what happens to the key of a request that
 * succeeded with a response that is not stored, in place of the
 * `unstorableResponse` of {@link layer}. See {@link Options}.
 */
export class UnstorableResponse extends Context.Service<
  UnstorableResponse,
  "release" | "retain"
>()("effect-idempotency/UnstorableResponse") {}

/** The settings one set of annotations gives. */
const fromAnnotations = (
  annotations: Context.Context<never>,
): EndpointOptions.Inputs => ({
  requireKey: Context.getOrUndefined(annotations, RequireKey),
  fingerprintBody: Context.getOrUndefined(annotations, FingerprintBody),
  fingerprintHeaders: Context.getOrUndefined(annotations, FingerprintHeaders),
  retention: Context.getOrUndefined(annotations, Retention),
  lockExpiry: Context.getOrUndefined(annotations, LockExpiry),
  maxStoredBytes: Context.getOrUndefined(annotations, MaxStoredBytes),
  storeStatus: Context.getOrUndefined(annotations, StoreStatus),
  unstorableResponse: Context.getOrUndefined(annotations, UnstorableResponse),
});

/**
 * Declares an idempotency middleware: an `HttpApiMiddleware.Service` class
 * with the idempotency errors already declared.
 *
 * The class is part of the API definition, so it can be shared with a client.
 * Name the services its scope reads in `requires`; they must be provided by
 * a middleware added to the endpoint after this one, which runs outside it.
 *
 * ```ts
 * class PaymentIdempotency extends Idempotency.Service<
 *   PaymentIdempotency,
 *   { requires: CurrentUser }
 * >()("app/PaymentIdempotency") {}
 * ```
 */
export const Service =
  <Self, Config extends { requires?: unknown } = { requires: never }>() =>
  <const Id extends string>(id: Id) =>
    HttpApiMiddleware.Service<Self, Config>()(id, { error: errors });

/**
 * The options of {@link layer}.
 *
 * Every option but `scope` is a default that an endpoint can replace with
 * the annotation of the same name, such as {@link Retention} for
 * `retention`. For each setting an endpoint's own annotation wins, then its
 * group's, then the option here, then the built-in default.
 */
export interface Options<Requires> {
  /**
   * Who a key belongs to, read once per request. A key is unique within its
   * scope, so two callers that send the same key do not see each other's
   * responses. Return the caller's id on an API with accounts.
   *
   * With a constant scope, every caller shares one set of keys: whoever sends
   * a key and request that were used before gets the stored response, cookies
   * included. Only use one on an API where that is acceptable.
   */
  readonly scope: Effect.Effect<string, never, Requires | HttpRouter.Provided>;
  /** How long a stored response is replayed. Defaults to 24 hours. */
  readonly retention?: Duration.Input | undefined;
  /**
   * How long a request may hold a key before another request may take it.
   * It matters when a process dies mid-request. Make it longer than the
   * slowest handler, streamed response included: a retry that arrives after
   * it runs the handler again, alongside the first request. Defaults to 5
   * minutes.
   */
  readonly lockExpiry?: Duration.Input | undefined;
  /**
   * The largest response body that is stored. A larger response is sent but
   * not stored, and what happens to its key is up to `unstorableResponse`.
   * It bounds what one key takes in the store, and the memory a streamed
   * response takes while it is read. Defaults to 1 MiB.
   */
  readonly maxStoredBytes?: ByteSize.Input | undefined;
  /**
   * Whether a request without an `Idempotency-Key` is refused. Defaults to
   * `true`. See {@link RequireKey}.
   */
  readonly requireKey?: boolean | undefined;
  /**
   * Whether the body is part of the fingerprint. Defaults to `true`. See
   * {@link FingerprintBody}.
   */
  readonly fingerprintBody?: boolean | undefined;
  /**
   * Request headers whose values are part of the fingerprint. Defaults to
   * none. See {@link FingerprintHeaders}.
   */
  readonly fingerprintHeaders?: ReadonlyArray<string> | undefined;
  /**
   * Which statuses of a response the handler returns are stored. Defaults to
   * a status below 400; one of 500 or above is never stored. See
   * {@link StoreStatus}.
   */
  readonly storeStatus?: ((status: number) => boolean) | undefined;
  /**
   * What happens to the key of a request that succeeded with a response that
   * is not stored: one over `maxStoredBytes`, or whose body is a file or form
   * data.
   *
   * - `"release"`, the default: the key is released, so a retry runs the
   *   handler again.
   * - `"retain"`: the key is kept for `retention` as completed, without the
   *   response. A retry fails with `IdempotencyKeyResponseUnavailable`, and
   *   the handler does not run again. A streamed response is read to the end
   *   first, as one within the limit is, and the key is kept only if the
   *   stream ends: one that fails, or is given up, is released. A stream
   *   whose client has gone is then read on past the limit, until it ends or
   *   `lockExpiry` passes, holding what the handler opened for it.
   *
   * A file or form data body is sent after the middleware returns, so a
   * failure while it is sent is not seen: its key is kept as soon as the
   * handler returns it.
   */
  readonly unstorableResponse?: "release" | "retain" | undefined;
}

/**
 * Provides an idempotency middleware declared with {@link Service}.
 *
 * For each request the middleware reads the key and claims it in the
 * `IdempotencyStore`:
 *
 * - No `Idempotency-Key` header fails with `IdempotencyKeyMissing`, and one
 *   that is not a valid key with `IdempotencyKeyInvalid`.
 * - A new key runs the handler. If it succeeds with a status below 400, the
 *   response is stored and sent. If it fails, dies, or answers 400 or above,
 *   the key is released and the next request with it runs the handler again.
 *   That is by default: an endpoint's `StoreStatus` and `Retention` change
 *   which responses are stored.
 * - A key used before with a different request fails with
 *   `IdempotencyKeyMismatch`.
 * - A key whose first request is still running fails with
 *   `IdempotencyKeyInProgress`.
 * - A key whose first request succeeded gets the stored response, with the
 *   `Idempotent-Replayed: true` header added.
 *
 * Once a request has claimed its key the middleware does not let it be
 * interrupted, so a client that timed out and disconnected finds the response
 * stored when it retries. A handler that can hang needs its own timeout.
 *
 * The response is stored with any change the handler registered for it, such
 * as `HttpApiBuilder.securitySetCookie`, also when the client has gone before
 * it is sent.
 *
 * A response whose body is a stream is sent as it is read, and stored once
 * it has ended; until then a retry fails with `IdempotencyKeyInProgress`. If
 * the client goes, the stream is still read to the end. If it fails, the key
 * is released. A response whose body is a file or form data is sent but not
 * stored, and neither is one over `maxStoredBytes`. Their keys are released,
 * unless `unstorableResponse` is `"retain"`: then a retry fails with
 * `IdempotencyKeyResponseUnavailable` for the `retention`, after the checks
 * above, so a different request still fails with `IdempotencyKeyMismatch`.
 *
 * If the store fails to claim the key, the request dies and the handler does
 * not run. If it fails to store a response, the response is still sent and
 * the key stays claimed until `lockExpiry`.
 *
 * Each request is counted in the metrics of `IdempotencyMetrics`, and each
 * store call is timed there and traced in a span of its own.
 *
 * An endpoint or a group can change these settings with annotations: see
 * {@link Options}. The layer dies when an option cannot be used, such as a
 * duration that does not parse, and so does the layer of a group with an
 * endpoint whose annotations cannot be used, so the server does not start.
 */
export const layer = <Id, Requires>(
  service: Context.Service<
    Id,
    HttpApiMiddleware.HttpApiMiddleware<never, Errors, Requires>
  >,
  options: Options<Requires>,
): Layer.Layer<Id, never, IdempotencyStore> =>
  make(
    service,
    options,
    Effect.map(IdempotencyStore, (store): Execution.Execution => ({
      store,
      run: Execution.runPlain,
    })),
  );

/**
 * The middleware of {@link layer} and {@link layerTransactional}, which
 * differ in how a claimed request runs its handler and first stores its
 * response.
 */
const make = <Id, Requires, R>(
  service: Context.Service<
    Id,
    HttpApiMiddleware.HttpApiMiddleware<never, Errors, Requires>
  >,
  options: Options<Requires>,
  execution: Effect.Effect<Execution.Execution, never, R>,
): Layer.Layer<Id, never, Exclude<R, Scope.Scope>> =>
  Layer.effect(
    service,
    Effect.gen(function* () {
      const { run, store: plainStore } = yield* execution;
      const store = Telemetry.instrumentStore(plainStore);
      const digest = yield* Digest.Digest;
      const defaults: EndpointOptions.Inputs = options;
      const checked = EndpointOptions.resolve([defaults]);
      if (Result.isFailure(checked)) {
        return yield* Effect.die(
          new Error(`effect-idempotency: ${checked.failure}`),
        );
      }
      // The fibers that read streamed responses. They outlive the request
      // that started them, and are interrupted when the layer is released.
      const streams = yield* FiberSet.make();
      // What is stored in place of a response that is not, made once: the
      // problem a retry is answered with, which is all a reader that does not
      // know `notStored` finds. It is made whatever the layer's own
      // `unstorableResponse`, since an endpoint can set its own.
      const unavailableResponse = StoredResponse.fromResponse(
        yield* HttpServerRespondable.toResponse(
          new IdempotencyKeyResponseUnavailable(),
        ),
      );

      // `HttpApiBuilder` applies a middleware once per endpoint, when it
      // builds the routes, so the settings are decided once per endpoint and
      // not once per request. That is while the layer of the endpoint's group
      // is built, so an annotation that cannot be used fails it, and the
      // server does not start, rather than failing every request later.
      return service.of((httpEffect, { endpoint, group }) => {
        const resolved = EndpointOptions.resolve([
          fromAnnotations(endpoint.annotations),
          fromAnnotations(group.annotations),
          defaults,
        ]);
        if (Result.isFailure(resolved)) {
          throw new Error(
            `effect-idempotency: the endpoint ${group.identifier}.${endpoint.identifier}: ${resolved.failure}`,
          );
        }
        const settings = resolved.success;
        const { retention, lockExpiry, maxStoredBytes } = settings;
        const lockExpiryMillis = Duration.toMillis(lockExpiry);
        const unavailable =
          settings.unstorableResponse === "retain"
            ? unavailableResponse
            : undefined;
        return Effect.gen(function* () {
          const request = yield* HttpServerRequest.HttpServerRequest;
          const header = request.headers[IdempotencyKey.headerName];
          if (header === undefined) {
            if (settings.requireKey) {
              yield* Telemetry.request("missing_key");
              return yield* new IdempotencyKeyMissing();
            }
            // An optional key that was not sent: the request runs as if the
            // middleware were not there.
            yield* Telemetry.request("skipped");
            return yield* httpEffect;
          }
          const key = IdempotencyKey.parse(header);
          if (key === undefined) {
            yield* Telemetry.request("invalid_key");
            return yield* new IdempotencyKeyInvalid();
          }

          const scope = yield* options.scope;
          // A body over `HttpIncomingMessage.MaxBodySize` fails to read, and
          // the defect is answered `413`.
          const body = settings.fingerprintBody
            ? yield* Effect.orDie(request.arrayBuffer)
            : undefined;
          const fingerprint = yield* Effect.provideService(
            Fingerprint.make(request, body, {
              headers: settings.fingerprintHeaders,
              salt: [scope, key],
            }),
            Digest.Digest,
            digest,
          );
          // The handler reads the body the middleware read, whatever form its
          // payload takes.
          const handler =
            body === undefined
              ? httpEffect
              : Effect.provideService(
                  httpEffect,
                  HttpServerRequest.HttpServerRequest,
                  BufferedRequest.make(request, body),
                );

          // From the claim on, the request cannot be interrupted. A client
          // that gives up and disconnects would otherwise stop the handler
          // part way, and its retry would run the side effect a second time.
          return yield* Effect.uninterruptible(
            Effect.gen(function* () {
              const result = yield* store
                .claim({ scope, key, fingerprint, lockExpiry })
                .pipe(
                  Effect.tapCause(() => Telemetry.request("store_error")),
                  Effect.orDie,
                );
              if (result._tag !== "Claimed") {
                if (result.fingerprint !== fingerprint) {
                  yield* Telemetry.request("mismatch");
                  return yield* new IdempotencyKeyMismatch();
                }
                if (result._tag === "InProgress") {
                  yield* Telemetry.request("in_progress");
                  return yield* new IdempotencyKeyInProgress();
                }
                // Answered whatever this middleware's own option, so a key
                // kept under `"retain"` stays kept for its retention.
                if (result.response.notStored !== undefined) {
                  yield* Telemetry.request("unavailable");
                  return yield* new IdempotencyKeyResponseUnavailable();
                }
                yield* Telemetry.request("replayed");
                return HttpServerResponse.setHeader(
                  StoredResponse.toResponse(result.response),
                  replayedHeader,
                  "true",
                );
              }
              yield* Telemetry.request("claimed");
              const claimedAt = yield* Clock.currentTimeMillis;

              // Counts what became of the response, once: a response that is
              // stored again when it changes is not counted again.
              let settled = false;
              let streaming = false;
              const settle = (outcome: IdempotencyMetrics.ResponseOutcome) =>
                Effect.suspend(() => {
                  if (settled) return Effect.void;
                  settled = true;
                  return Effect.flatMap(Clock.currentTimeMillis, (now) =>
                    Telemetry.response(outcome, {
                      lockExpired: now - claimedAt >= lockExpiryMillis,
                      annotate: !streaming,
                    }),
                  );
                });

              const release = Effect.catchCause(
                store.release(result.claim),
                (cause) =>
                  Effect.logError(
                    "effect-idempotency: could not release the key",
                    cause,
                  ),
              );
              // A handler can register a change to be made to its response
              // just before it is sent, as `HttpApiBuilder.securitySetCookie`
              // does, and a replay has to carry that change. Effect makes
              // those changes in the order they were registered, so the two
              // handlers registered here, one before the handler runs and one
              // after, see the response before and after them.
              const sent: {
                /** The handler's response, once it is stored. */
                stored?: HttpServerResponse.HttpServerResponse;
                /** The error response the stored one stood in for. */
                displaced?: HttpServerResponse.HttpServerResponse;
              } = {};
              // When the request fails after the handler succeeded, most
              // often because the client has gone, Effect makes the changes
              // to the error response it then sends. The handler meant them
              // for the response that is stored, so that one takes its place
              // until they are made.
              // A stored response can itself have an error status, with
              // `storeStatus`, and is told from the error response by its
              // body.
              yield* HttpEffect.appendPreResponseHandler((_request, response) =>
                Effect.sync(() => {
                  if (
                    sent.stored === undefined ||
                    response.status < 400 ||
                    (response.status === sent.stored.status &&
                      response.body === sent.stored.body)
                  )
                    return response;
                  sent.displaced = response;
                  return sent.stored;
                }),
              );

              // What the handler opens for its response, such as a database
              // cursor its stream reads from, lives in a scope of its own.
              // It closes once the request has finished, the changes made to
              // the response before it is sent included, and, for a streamed
              // response, once the fiber that reads the stream has finished
              // too: whichever comes last. The server closes the request's
              // scope when a client leaves a streamed response, but the
              // middleware reads on, so that alone is not enough. Effect
              // closes a request's scope the same way when its body is a
              // stream, and with the stream's exit when there is one.
              const requestScope = yield* Scope.Scope;
              const handlerScope = yield* Scope.make();
              const handlerScopeJoin: {
                parts: number;
                request?: Exit.Exit<unknown, unknown>;
                stream?: Exit.Exit<unknown, unknown>;
              } = { parts: 1 };
              const leaveHandlerScope = (
                part: "request" | "stream",
                exit: Exit.Exit<unknown, unknown>,
              ) =>
                Effect.suspend(() => {
                  handlerScopeJoin[part] = exit;
                  handlerScopeJoin.parts -= 1;
                  return handlerScopeJoin.parts === 0
                    ? Scope.close(handlerScope, handlerScopeJoin.stream ?? exit)
                    : Effect.void;
                });
              yield* Scope.addFinalizerExit(requestScope, (exit) =>
                leaveHandlerScope("request", exit),
              );

              const outcome = yield* run({
                claim: result.claim,
                handler: Effect.provideService(
                  handler,
                  Scope.Scope,
                  handlerScope,
                ),
                settings,
              });
              if (outcome._tag === "Failed") {
                yield* release;
                yield* settle(outcome.outcome ?? "handler_failed");
                return yield* Effect.failCause(outcome.cause);
              }
              if (outcome._tag === "Discarded") {
                yield* release;
                yield* settle(outcome.outcome);
                return outcome.response;
              }
              const returned = outcome.response;
              // A status the endpoint's `storeStatus` does not store is not a
              // result to keep, and its key is always released, whatever
              // `unstorableResponse` says. By default that is 400 and above:
              // `HttpApi` answers some request errors, such as an unsupported
              // content type, with a response and not with a failure. A
              // response stored already passed these checks.
              const storeStatus =
                outcome.stored ||
                (yield* Execution.storesStatus(settings, returned.status));
              const kind = StoredResponse.storable(returned);
              // An error response without a body cannot be told from one
              // that Effect sends in its place when the request fails after
              // the handler, which shares the same empty body, so it is not
              // stored. See the pre-response handler above.
              const emptyError =
                returned.status >= 400 &&
                kind._tag === "Bytes" &&
                kind.body === undefined;
              if (!storeStatus || emptyError) {
                yield* release;
                yield* settle(
                  returned.status >= 400 ? "error_status" : "not_stored",
                );
                return returned;
              }
              // With a retention of zero or less nothing is kept.
              if (!Duration.isPositive(retention)) {
                yield* release;
                yield* settle("not_stored");
                return returned;
              }

              // A success whose response is not stored: its key is released,
              // or kept with a record that it completed, without the response.
              const unstored = (reason: "TooLarge" | "Unsupported") =>
                unavailable === undefined
                  ? Effect.andThen(
                      release,
                      settle(
                        reason === "TooLarge" ? "over_limit" : "unstorable",
                      ),
                    )
                  : Effect.matchCauseEffect(
                      store.complete(
                        result.claim,
                        {
                          ...unavailable,
                          notStored: { status: returned.status, reason },
                        },
                        retention,
                      ),
                      {
                        onSuccess: () =>
                          settle(
                            reason === "TooLarge"
                              ? "over_limit_retained"
                              : "unstorable_retained",
                          ),
                        onFailure: (cause) =>
                          Effect.andThen(
                            Effect.logError(
                              "effect-idempotency: could not store that the request completed",
                              cause,
                            ),
                            settle("store_error"),
                          ),
                      },
                    );
              if (kind._tag === "None") {
                yield* unstored("Unsupported");
                return returned;
              }
              if (
                kind._tag === "Bytes" &&
                (kind.body?.length ?? 0) > maxStoredBytes
              ) {
                yield* unstored("TooLarge");
                return returned;
              }

              // What is written to the store: the latest form of the response
              // and, once it is known, its body. A streamed body is known when
              // the stream ends, and the response can change before it is sent,
              // in either order, so each event writes again. The writes are
              // made one at a time and each writes the latest state, so an
              // earlier one cannot land after a later one.
              const latest: {
                response: HttpServerResponse.HttpServerResponse;
                body?: { readonly bytes: Uint8Array | undefined };
              } = {
                response: returned,
                ...(kind._tag === "Bytes"
                  ? { body: { bytes: kind.body } }
                  : {}),
              };
              const writes = yield* Semaphore.make(1);
              const write = writes.withPermit(
                Effect.suspend(() =>
                  latest.body === undefined
                    ? Effect.void
                    : Effect.matchCauseEffect(
                        store.complete(
                          result.claim,
                          StoredResponse.make(
                            latest.response,
                            latest.body.bytes,
                          ),
                          retention,
                        ),
                        {
                          onSuccess: () => settle("stored"),
                          onFailure: (cause) =>
                            Effect.andThen(
                              Effect.logError(
                                "effect-idempotency: could not store the response",
                                cause,
                              ),
                              settle("store_error"),
                            ),
                        },
                      ),
                ),
              );

              // A response in memory is stored here, before anything else can
              // go wrong: from now on a retry is answered with it and the
              // handler does not run again. A streamed one is stored by the
              // fiber that reads it, when it ends.
              // The fiber that reads a streamed response holds the handler's
              // scope open too, through a scope of its own that it closes when
              // it has finished.
              streaming = kind._tag === "Stream";
              const streamScope =
                kind._tag === "Stream" ? yield* Scope.make() : undefined;
              if (streamScope !== undefined) {
                handlerScopeJoin.parts += 1;
                yield* Scope.addFinalizerExit(streamScope, (exit) =>
                  leaveHandlerScope("stream", exit),
                );
              }
              const streamed =
                streamScope !== undefined
                  ? yield* StreamedResponse.make({
                      response: returned,
                      maxBytes: maxStoredBytes,
                      fibers: streams,
                      onEnd: (bytes) => {
                        latest.body = { bytes };
                        return write;
                      },
                      onTooLarge:
                        unavailable === undefined
                          ? undefined
                          : unstored("TooLarge"),
                      onDiscard: (reason) =>
                        Effect.andThen(release, settle(discarded[reason])),
                      scope: streamScope,
                      // Past the lock expiry another request may hold the key,
                      // so a stream nobody reads is not read for longer.
                      abandonAfter: Effect.flatMap(
                        Clock.currentTimeMillis,
                        (now) =>
                          Effect.sleep(
                            Math.max(
                              0,
                              Duration.toMillis(lockExpiry) - (now - claimedAt),
                            ),
                          ),
                      ),
                    })
                  : undefined;
              if (streamed === undefined) {
                yield* outcome.stored ? settle("stored") : write;
              }
              const outgoing = streamed?.response ?? returned;
              sent.stored = outgoing;
              // Stores the response again if the handler's changes were made
              // to it, and sends on the response that was on its way. If that
              // is not the streamed response, nobody will read its stream.
              yield* HttpEffect.appendPreResponseHandler(
                (_request, response) => {
                  const next = sent.displaced ?? response;
                  const detach =
                    streamed !== undefined && next.body !== outgoing.body
                      ? streamed.detach
                      : Effect.void;
                  if (!isChanged(response, outgoing))
                    return Effect.as(detach, next);
                  latest.response = response;
                  return Effect.as(
                    Effect.andThen(detach, Effect.uninterruptible(write)),
                    next,
                  );
                },
              );
              return outgoing;
            }),
          );
        });
      });
    }),
  ).pipe(Layer.provide(Digest.layerWebCrypto));

/** The options of {@link layerTransactional}. */
export interface TransactionalOptions<Requires>
  extends Options<Requires>, SqlOptions {}

/**
 * Provides an idempotency middleware declared with {@link Service} whose
 * handler runs in a transaction of the `SqlClient`, and whose response is
 * stored in that same transaction. A handler's writes to the database then
 * commit together with its stored response, or not at all: a crash, a failed
 * write or a lost key cannot leave the writes done and the key unanswered,
 * nor the response stored and the writes undone.
 *
 * The keys are kept as `IdempotencyStore.layerSql` keeps them, in PostgreSQL,
 * MySQL or SQLite, in the table named by `table`. The middleware takes no
 * `IdempotencyStore`: it reads and writes the table through the `SqlClient`
 * it is provided with. Provide it with the very `SqlClient` the handlers
 * use, as one layer: a transaction belongs to one client, and a write made
 * through another is not part of it.
 *
 * It answers as {@link layer} does, with these differences:
 *
 * - The key is claimed before the transaction begins, and the claim commits
 *   on its own, so that another request with the key gets
 *   `IdempotencyKeyInProgress` while the handler runs. On a client with one
 *   connection, as Effect's SQLite clients, that request waits for the
 *   transaction instead.
 * - The transaction commits only with the response stored in it. A handler
 *   that fails or dies, or whose response is not stored, has its writes
 *   rolled back, and the key is released. A response is stored as with
 *   {@link layer}: by the endpoint's `storeStatus`, with a body in memory of
 *   at most `maxStoredBytes`, and a retention above zero.
 * - The response is stored before the transaction commits, and only if the
 *   key is still this request's. If its lock expired and another request
 *   took it, the transaction rolls back and the request fails with
 *   `IdempotencyKeyInProgress`. A retry then gets what that request answers.
 * - A response of 400 or above that is not stored is still sent. A success
 *   that is not stored, such as a streamed body, dies instead, since the
 *   writes it reports were undone: `unstorableResponse` does not apply.
 * - On an endpoint whose key is optional, a request without one runs the
 *   handler without a transaction.
 * - A change the handler registers for its response, such as
 *   `HttpApiBuilder.securitySetCookie`, is made after the commit, and stored
 *   as {@link layer} stores it: if that write fails, a replay lacks it.
 *
 * What the handler does outside the database, such as calling another API or
 * sending an email, is not undone by a rollback, and runs again on a retry.
 * On PostgreSQL a statement that fails aborts the transaction, even when the
 * handler recovers from it: run such a statement in a nested
 * `sql.withTransaction`. On MySQL a deadlock, or a statement that defines a
 * table, ends the transaction, and what follows commits on its own: the
 * response is then not stored, and the request dies. A finalizer of the handler's scope runs after the
 * transaction has ended, and cannot use it: use `sql.afterCommit` for SQL
 * that follows the commit.
 *
 * ```ts
 * const PaymentIdempotencyLive = Idempotency.layerTransactional(
 *   PaymentIdempotency,
 *   { scope: Effect.map(CurrentUser, (user) => user.id) },
 * )
 *
 * const ServerLive = HttpApiBuilder.layer(Api).pipe(
 *   Layer.provide([PaymentsLive, PaymentIdempotencyLive]),
 *   Layer.provide(PgClient.layer({ url })),
 * )
 * ```
 */
export const layerTransactional = <Id, Requires>(
  service: Context.Service<
    Id,
    HttpApiMiddleware.HttpApiMiddleware<never, Errors, Requires>
  >,
  options: TransactionalOptions<Requires>,
): Layer.Layer<Id, never, SqlClient.SqlClient> =>
  make(
    service,
    options,
    Effect.provide(
      Transactional.make({ table: options.table }),
      SecureRandom.layerWebCrypto,
    ),
  );
