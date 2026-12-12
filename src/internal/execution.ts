import { type Cause, Effect, Exit } from "effect";
import type { HttpServerResponse } from "effect/http";
import type { IdempotencyKeyInProgress } from "../IdempotencyError.ts";
import type { ResponseOutcome } from "../IdempotencyMetrics.ts";
import type { Claim, IdempotencyStore } from "../IdempotencyStore.ts";
import type { Settings } from "./endpointOptions.ts";

/** What running the handler of a claimed request came to. */
export type Outcome<E> =
  /**
   * The request fails with `cause`, and the key is released. `outcome` is
   * what the metrics count, `handler_failed` when it is absent.
   */
  | {
      readonly _tag: "Failed";
      readonly cause: Cause.Cause<E>;
      readonly outcome?: ResponseOutcome;
    }
  /** `response` is sent, not stored, and the key is released. */
  | {
      readonly _tag: "Discarded";
      readonly response: HttpServerResponse.HttpServerResponse;
      readonly outcome: ResponseOutcome;
    }
  /**
   * The handler returned `response`. `stored` says whether it has been
   * stored already; if not, the middleware decides whether to store it.
   */
  | {
      readonly _tag: "Returned";
      readonly response: HttpServerResponse.HttpServerResponse;
      readonly stored: boolean;
    };

/** What the middleware gives the handler of a claimed request to run. */
export interface RunOptions<E, R> {
  readonly claim: Claim;
  readonly handler: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>;
  /** The settings of the request's endpoint. */
  readonly settings: Settings;
}

/** A store, and a way to run the handler of a claimed request. */
export interface Execution {
  readonly store: IdempotencyStore["Service"];
  readonly run: <E, R>(
    options: RunOptions<E, R>,
  ) => Effect.Effect<Outcome<E | IdempotencyKeyInProgress>, never, R>;
}

/**
 * Whether the endpoint's `storeStatus` stores a response with `status`. A
 * predicate that throws stores nothing: the handler has run, so its response
 * is still sent and its key released.
 */
export const storesStatus = (
  settings: Settings,
  status: number,
): Effect.Effect<boolean> =>
  Effect.catch(
    Effect.try({
      try: () => settings.storeStatus(status),
      catch: (cause) => cause,
    }),
    (cause) =>
      Effect.as(
        Effect.logError(
          "effect-idempotency: storeStatus threw, so the response is not stored",
          cause,
        ),
        false,
      ),
  );

/** Runs the handler as it is. The middleware decides what to store after. */
export const runPlain: Execution["run"] = ({ handler }) =>
  Effect.map(
    Effect.exit(handler),
    Exit.match({
      onFailure: (cause) => ({ _tag: "Failed", cause }),
      onSuccess: (response) => ({ _tag: "Returned", response, stored: false }),
    }),
  );
