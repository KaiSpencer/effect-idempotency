/**
 * The metrics the middleware records, as `Metric` handles.
 *
 * They are Effect metrics, so they reach whatever exporter the application
 * already runs, such as `OtlpMetrics` or `PrometheusMetrics`, with nothing to
 * set up here. Read one in a test with `Metric.value`, after narrowing it to
 * a series with `Metric.withAttributes`:
 *
 * ```ts
 * const replays = yield* Metric.value(
 *   IdempotencyMetrics.requests.pipe(
 *     Metric.withAttributes({ outcome: "replayed" }),
 *   ),
 * )
 * ```
 *
 * Every attribute takes one of a few fixed values, listed below, so the
 * number of series is fixed too. No key, scope, path, query string, header,
 * cookie or body is ever an attribute, of a metric or of a span. A store
 * call that fails records its failure on its span as the store reports it,
 * as the middleware's log does.
 *
 * @module
 */
import { Metric } from "effect";

/**
 * What the middleware did with a request, in the `outcome` attribute of
 * {@link requests}:
 *
 * - `claimed`: the key was free, so the handler ran.
 * - `replayed`: the stored response was sent.
 * - `in_progress`: the key's first request was still running, and the
 *   request failed with `IdempotencyKeyInProgress`.
 * - `mismatch`: the key was used before with another request, and the
 *   request failed with `IdempotencyKeyMismatch`.
 * - `unavailable`: the key's first request succeeded with a response that
 *   was not stored, kept under `unstorableResponse: "retain"`, and the
 *   request failed with `IdempotencyKeyResponseUnavailable`.
 * - `missing_key`: there was no `Idempotency-Key` header, where one is
 *   required.
 * - `skipped`: there was no `Idempotency-Key` header, where the endpoint
 *   makes it optional with `Idempotency.RequireKey`, so the handler ran
 *   without the middleware.
 * - `invalid_key`: the header was not a valid key.
 * - `store_error`: the store failed to claim the key, so the request died.
 */
export type RequestOutcome =
  | "claimed"
  | "replayed"
  | "in_progress"
  | "mismatch"
  | "unavailable"
  | "missing_key"
  | "skipped"
  | "invalid_key"
  | "store_error";

/** Every {@link RequestOutcome}. */
export const requestOutcomes: ReadonlyArray<RequestOutcome> = [
  "claimed",
  "replayed",
  "in_progress",
  "mismatch",
  "unavailable",
  "missing_key",
  "skipped",
  "invalid_key",
  "store_error",
];

/**
 * What became of the response of a `claimed` request, in the `outcome`
 * attribute of {@link responses}. Only `stored` and the two `_retained`
 * outcomes keep the key; every other outcome but `store_error` releases it,
 * so a retry runs the handler again.
 *
 * - `stored`: the store accepted the response. For a streamed response,
 *   once the stream had ended. A store ignores the response of a claim
 *   another request has taken over since, and says nothing, so such a
 *   response is counted here too, and in {@link lockExpired}.
 * - `store_error`: the store failed to write it, or, under
 *   `unstorableResponse: "retain"`, the record kept in its place. The key
 *   stays claimed until `lockExpiry`. The first write counts: if it fails
 *   and the write made when the handler's changes reach the response
 *   succeeds, the response is stored but counted here.
 * - `handler_failed`: the handler failed or died.
 * - `error_status`: the handler answered with a status of 400 or above
 *   that is not stored: by default any, and otherwise one the endpoint's
 *   `Idempotency.StoreStatus` refuses, or one without a body.
 * - `not_stored`: the handler answered with a status below 400 that the
 *   endpoint's `Idempotency.StoreStatus` refuses, or the endpoint's
 *   retention is zero.
 * - `unstorable`: the body was a file or form data.
 * - `over_limit`: the body, streamed or not, was over `maxStoredBytes`.
 * - `unstorable_retained`, `over_limit_retained`: as `unstorable` and
 *   `over_limit`, under `unstorableResponse: "retain"`: the store accepted
 *   the record that the request succeeded, without its response, and a retry
 *   fails with `IdempotencyKeyResponseUnavailable`. A streamed one is counted
 *   once the stream had ended.
 * - `stream_failed`: the stream failed, or was interrupted when the layer
 *   was released.
 * - `stream_abandoned`: the client had gone and the stream was still running
 *   when `lockExpiry` had passed, so the middleware stopped reading it.
 * - `rolled_back`: under `Idempotency.layerTransactional`, the handler
 *   succeeded with a response to store, but its transaction did not commit
 *   with it: another request had taken the key, which then answers for it,
 *   or the response could not be written, or the transaction could not
 *   begin or commit, and the key is released.
 */
export type ResponseOutcome =
  | "stored"
  | "store_error"
  | "handler_failed"
  | "error_status"
  | "not_stored"
  | "unstorable"
  | "over_limit"
  | "unstorable_retained"
  | "over_limit_retained"
  | "stream_failed"
  | "stream_abandoned"
  | "rolled_back";

/** Every {@link ResponseOutcome}. */
export const responseOutcomes: ReadonlyArray<ResponseOutcome> = [
  "stored",
  "store_error",
  "handler_failed",
  "error_status",
  "not_stored",
  "unstorable",
  "over_limit",
  "unstorable_retained",
  "over_limit_retained",
  "stream_failed",
  "stream_abandoned",
  "rolled_back",
];

/** A call the middleware makes to the store, in the `operation` attribute. */
export type StoreOperation = "claim" | "complete" | "release";

/** Every {@link StoreOperation}. */
export const storeOperations: ReadonlyArray<StoreOperation> = [
  "claim",
  "complete",
  "release",
];

/** Whether a store call succeeded, in the `outcome` attribute. */
export type StoreOutcome = "success" | "failure";

/** Every {@link StoreOutcome}. */
export const storeOutcomes: ReadonlyArray<StoreOutcome> = [
  "success",
  "failure",
];

/**
 * Counts the requests that reach the middleware, by `outcome`
 * ({@link RequestOutcome}): those without a valid key, and those that reach
 * the claim, once each. A request that fails in between is not counted, such
 * as one whose body is over the server's size limit, or whose client goes
 * while its body is read.
 *
 * The replay rate is `replayed` over the total, and the conflict rate
 * `in_progress` and `mismatch` over it.
 */
export const requests = Metric.counter("effect_idempotency_requests", {
  description:
    "Requests handled by the idempotency middleware, by what it did with them",
  incremental: true,
});

/**
 * Counts what became of the response of each `claimed` request, once per
 * request, by `outcome` ({@link ResponseOutcome}).
 *
 * A response that is not streamed is counted before it is sent. A streamed
 * one is counted when the middleware has finished reading it, which can be
 * after its client has gone. Until then the totals of `claimed` and of this
 * metric differ by the streams being read.
 */
export const responses = Metric.counter("effect_idempotency_responses", {
  description:
    "Responses of handlers the idempotency middleware ran, by whether and why they were stored or not",
  incremental: true,
});

/**
 * Times each call the middleware makes to the `IdempotencyStore`, by
 * `operation` ({@link StoreOperation}) and `outcome` ({@link StoreOutcome}),
 * in milliseconds. Its count with `outcome` `failure` is the number of store
 * failures.
 *
 * It times every store, a store of your own included, since it is measured
 * around the calls and not inside the store.
 */
export const storeDuration = Metric.timer("effect_idempotency_store_duration", {
  description:
    "Time taken by each call the idempotency middleware made to its store",
  // From 1 millisecond to about 16 seconds.
  boundaries: Metric.exponentialBoundaries({ start: 1, factor: 2, count: 15 }),
});

/**
 * Counts the `claimed` requests whose lock had expired by the time the
 * middleware stored or released their response: they took longer than
 * `lockExpiry`. Another request with the same key may have taken it over
 * and run the handler a second time.
 *
 * The store does not say whether a claim took a key from an expired claim,
 * so a takeover itself is not counted. This is the case that allows one.
 * When it is not zero, raise `lockExpiry` or make the slow handler faster.
 */
export const lockExpired = Metric.counter("effect_idempotency_lock_expired", {
  description:
    "Requests that held their idempotency key longer than the lock expiry, so that another request could take it over",
  incremental: true,
});

/**
 * The names of the spans the middleware creates around its store calls. Each
 * is a child of the request's span, and carries no attribute.
 */
export const spanNames: Readonly<Record<StoreOperation, string>> = {
  claim: "IdempotencyStore.claim",
  complete: "IdempotencyStore.complete",
  release: "IdempotencyStore.release",
};

/**
 * The attributes the middleware sets on the span of the request it is in,
 * when there is one, as an HTTP server's tracing middleware opens.
 *
 * - `idempotency.outcome`: the request's {@link RequestOutcome}.
 * - `idempotency.response`: a `claimed` request's {@link ResponseOutcome},
 *   when it is known before the response is sent. A streamed response's is
 *   only in {@link responses}.
 */
export const spanAttributes = {
  outcome: "idempotency.outcome",
  response: "idempotency.response",
} as const;
