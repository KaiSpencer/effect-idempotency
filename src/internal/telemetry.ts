import { Clock, Duration, Effect, Exit, Metric } from "effect";
import * as IdempotencyMetrics from "../IdempotencyMetrics.ts";
import type { IdempotencyStore } from "../IdempotencyStore.ts";

/**
 * One handle per series, made once: `Metric.withAttributes` on every update
 * would allocate per request.
 */
const series = <const Value extends string, A>(
  values: ReadonlyArray<Value>,
  make: (value: Value) => A,
): Readonly<Record<Value, A>> =>
  Object.fromEntries(values.map((value) => [value, make(value)])) as Record<
    Value,
    A
  >;

const requests = series(IdempotencyMetrics.requestOutcomes, (outcome) =>
  Metric.withAttributes(IdempotencyMetrics.requests, { outcome }),
);

const responses = series(IdempotencyMetrics.responseOutcomes, (outcome) =>
  Metric.withAttributes(IdempotencyMetrics.responses, { outcome }),
);

const storeDuration = series(IdempotencyMetrics.storeOperations, (operation) =>
  series(IdempotencyMetrics.storeOutcomes, (outcome) =>
    Metric.withAttributes(IdempotencyMetrics.storeDuration, {
      operation,
      outcome,
    }),
  ),
);

/** Counts a request and sets its outcome on the request's span. */
export const request = (
  outcome: IdempotencyMetrics.RequestOutcome,
): Effect.Effect<void> =>
  Effect.andThen(
    Metric.update(requests[outcome], 1),
    Effect.annotateCurrentSpan(
      IdempotencyMetrics.spanAttributes.outcome,
      outcome,
    ),
  );

/**
 * Counts what became of a claimed request's response, and whether its lock
 * had expired by then.
 */
export const response = (
  outcome: IdempotencyMetrics.ResponseOutcome,
  options: {
    readonly lockExpired: boolean;
    /**
     * Whether to set the outcome on the current span. Not from the fiber that
     * reads a stream: the request's span may or may not have ended by then.
     */
    readonly annotate: boolean;
  },
): Effect.Effect<void> =>
  Effect.andThen(
    Metric.update(responses[outcome], 1),
    Effect.andThen(
      options.lockExpired
        ? Metric.update(IdempotencyMetrics.lockExpired, 1)
        : Effect.void,
      options.annotate
        ? Effect.annotateCurrentSpan(
            IdempotencyMetrics.spanAttributes.response,
            outcome,
          )
        : Effect.void,
    ),
  );

/** Times a store call, in a span of its own. */
const timed = <A, E>(
  operation: IdempotencyMetrics.StoreOperation,
  effect: Effect.Effect<A, E>,
): Effect.Effect<A, E> =>
  Effect.flatMap(Clock.currentTimeNanos, (start) =>
    Effect.onExit(effect, (exit) =>
      Effect.flatMap(Clock.currentTimeNanos, (end) =>
        Metric.update(
          storeDuration[operation][
            Exit.isSuccess(exit) ? "success" : "failure"
          ],
          Duration.nanos(end - start),
        ),
      ),
    ),
  ).pipe(
    // The stack would always point here, so it is not captured.
    Effect.withSpan(IdempotencyMetrics.spanNames[operation], undefined, {
      captureStackTrace: false,
    }),
  );

/**
 * The transactional mode's write of a response, timed and traced as the
 * store's `complete`.
 */
export const instrumentCompleteOwned =
  <Args extends ReadonlyArray<unknown>, A, E>(
    completeOwned: (...args: Args) => Effect.Effect<A, E>,
  ) =>
  (...args: Args): Effect.Effect<A, E> =>
    timed("complete", completeOwned(...args));

/** The store, with each call timed and traced. */
export const instrumentStore = (
  store: IdempotencyStore["Service"],
): IdempotencyStore["Service"] => ({
  claim: (options) => timed("claim", store.claim(options)),
  complete: (claim, response, retention) =>
    timed("complete", store.complete(claim, response, retention)),
  release: (claim) => timed("release", store.release(claim)),
});
