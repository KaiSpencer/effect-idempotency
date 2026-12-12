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
  ByteSize,
  Clock,
  Context,
  Duration,
  Effect,
  FiberSet,
  Layer,
  Scope,
  Semaphore,
} from "effect";
import { Digest, SecureRandom } from "effect/crypto";
import {
  HttpEffect,
  type HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";
import {
  type HttpApiEndpoint,
  type HttpApiGroup,
  HttpApiMiddleware,
} from "effect/http-api";
import type { SqlClient } from "effect/sql";
import {
  IdempotencyKeyInProgress,
  IdempotencyKeyInvalid,
  IdempotencyKeyMismatch,
  IdempotencyKeyMissing,
} from "./IdempotencyError.ts";
import * as IdempotencyKey from "./IdempotencyKey.ts";
import { IdempotencyStore, type SqlOptions } from "./IdempotencyStore.ts";
import * as BufferedRequest from "./internal/bufferedRequest.ts";
import * as Execution from "./internal/execution.ts";
import * as Fingerprint from "./internal/fingerprint.ts";
import * as StoredResponse from "./internal/storedResponse.ts";
import * as StreamedResponse from "./internal/streamedResponse.ts";
import * as Transactional from "./internal/transactional.ts";

/** The errors every idempotency middleware declares. */
export const errors = [
  IdempotencyKeyMissing,
  IdempotencyKeyInvalid,
  IdempotencyKeyMismatch,
  IdempotencyKeyInProgress,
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
 * Whether {@link FingerprintBody} is on for an endpoint. An annotation on the
 * group applies to the endpoints added to it after it, so the group's own
 * annotations are read too.
 */
const fingerprintsBody = (
  endpoint: HttpApiEndpoint.Top,
  group: HttpApiGroup.Top,
): boolean =>
  Context.getOrUndefined(endpoint.annotations, FingerprintBody) ??
  Context.getOrUndefined(group.annotations, FingerprintBody) ??
  true;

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

/** The options of {@link layer}. */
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
   * not stored, and its key is released, so a retry runs the handler again.
   * It bounds what one key takes in the store, and the memory a streamed
   * response takes while it is read. Defaults to 1 MiB.
   */
  readonly maxStoredBytes?: ByteSize.Input | undefined;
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
 * stored, and neither is one over `maxStoredBytes`; their keys are released.
 *
 * If the store fails to claim the key, the request dies and the handler does
 * not run. If it fails to store a response, the response is still sent and
 * the key stays claimed until `lockExpiry`.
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
      const { store, run } = yield* execution;
      const digest = yield* Digest.Digest;
      const retention = Duration.fromInputUnsafe(
        options.retention ?? "24 hours",
      );
      const lockExpiry = Duration.fromInputUnsafe(
        options.lockExpiry ?? "5 minutes",
      );
      const maxStoredBytes = ByteSize.toNumberUnsafe(
        options.maxStoredBytes === undefined
          ? ByteSize.mebibytes(1)
          : ByteSize.fromInputUnsafe(options.maxStoredBytes),
      );
      // The fibers that read streamed responses. They outlive the request
      // that started them, and are interrupted when the layer is released.
      const streams = yield* FiberSet.make();

      return service.of(
        Effect.fnUntraced(function* (httpEffect, { endpoint, group }) {
          const request = yield* HttpServerRequest.HttpServerRequest;
          const header = request.headers[IdempotencyKey.headerName];
          if (header === undefined) return yield* new IdempotencyKeyMissing();
          const key = IdempotencyKey.parse(header);
          if (key === undefined) return yield* new IdempotencyKeyInvalid();

          const scope = yield* options.scope;
          // A body over `HttpIncomingMessage.MaxBodySize` fails to read, and
          // the defect is answered `413`.
          const body = fingerprintsBody(endpoint, group)
            ? yield* Effect.orDie(request.arrayBuffer)
            : undefined;
          const fingerprint = yield* Effect.provideService(
            Fingerprint.make(request, body),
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
              const result = yield* Effect.orDie(
                store.claim({ scope, key, fingerprint, lockExpiry }),
              );
              if (result._tag !== "Claimed") {
                if (result.fingerprint !== fingerprint)
                  return yield* new IdempotencyKeyMismatch();
                if (result._tag === "InProgress")
                  return yield* new IdempotencyKeyInProgress();
                return HttpServerResponse.setHeader(
                  StoredResponse.toResponse(result.response),
                  replayedHeader,
                  "true",
                );
              }
              const claimedAt = yield* Clock.currentTimeMillis;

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
              yield* HttpEffect.appendPreResponseHandler((_request, response) =>
                Effect.sync(() => {
                  if (sent.stored === undefined || response.status < 400)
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
                maxStoredBytes,
                retention,
              });
              if (outcome._tag === "Failed") {
                yield* release;
                return yield* Effect.failCause(outcome.cause);
              }
              const { kind, response: returned } = outcome;
              if (kind._tag === "None") {
                yield* release;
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
                    : Effect.catchCause(
                        store.complete(
                          result.claim,
                          StoredResponse.make(
                            latest.response,
                            latest.body.bytes,
                          ),
                          retention,
                        ),
                        (cause) =>
                          Effect.logError(
                            "effect-idempotency: could not store the response",
                            cause,
                          ),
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
                      onDiscard: release,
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
              if (streamed === undefined && !outcome.stored) yield* write;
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
        }),
      );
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
 * The keys are kept as `IdempotencyStore.layerSql` keeps them, in PostgreSQL
 * or SQLite, in the table named by `table`. The middleware takes no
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
 * - A handler that fails, dies or answers 400 or above has its writes rolled
 *   back, and the key is released.
 * - The response is stored before the transaction commits, and only if the
 *   key is still this request's. If its lock expired and another request
 *   took it, the transaction rolls back and the request fails with
 *   `IdempotencyKeyInProgress`. A retry then gets what that request answers.
 * - Only a response whose body is in memory, and of at most
 *   `maxStoredBytes`, can be stored in the transaction. Any other success,
 *   such as a streamed body, rolls back and dies, and its key is released.
 * - A change the handler registers for its response, such as
 *   `HttpApiBuilder.securitySetCookie`, is made after the commit, and stored
 *   as {@link layer} stores it: if that write fails, a replay lacks it.
 *
 * What the handler does outside the database, such as calling another API or
 * sending an email, is not undone by a rollback, and runs again on a retry.
 * On PostgreSQL a statement that fails aborts the transaction, even when the
 * handler recovers from it: run such a statement in a nested
 * `sql.withTransaction`. A finalizer of the handler's scope runs after the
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
