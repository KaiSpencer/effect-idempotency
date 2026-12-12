import { type Cause, type Duration, Effect, Exit } from "effect";
import type { HttpServerResponse } from "effect/http";
import type { IdempotencyKeyInProgress } from "../IdempotencyError.ts";
import type { Claim, IdempotencyStore } from "../IdempotencyStore.ts";
import * as StoredResponse from "./storedResponse.ts";

/** What running the handler of a claimed request came to. */
export type Outcome<E> =
  /** The request fails with `cause`, and the key is released. */
  | { readonly _tag: "Failed"; readonly cause: Cause.Cause<E> }
  /**
   * The handler returned `response`. A `None` is sent and its key released.
   * `stored` says whether the response has been stored already.
   */
  | {
      readonly _tag: "Returned";
      readonly response: HttpServerResponse.HttpServerResponse;
      readonly kind: StoredResponse.Storable;
      readonly stored: boolean;
    };

/** What the middleware gives the handler of a claimed request to run. */
export interface RunOptions<E, R> {
  readonly claim: Claim;
  readonly handler: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>;
  readonly maxStoredBytes: number;
  readonly retention: Duration.Duration;
}

/** A store, and a way to run the handler of a claimed request. */
export interface Execution {
  readonly store: IdempotencyStore["Service"];
  readonly run: <E, R>(
    options: RunOptions<E, R>,
  ) => Effect.Effect<Outcome<E | IdempotencyKeyInProgress>, never, R>;
}

/**
 * How the middleware can keep a response the handler returned. An error
 * response is not stored, and `HttpApi` answers some request errors, such as
 * an unsupported content type, with a response and not with a failure. Nor
 * is a body in memory over `maxStoredBytes`.
 */
export const classify = (
  response: HttpServerResponse.HttpServerResponse,
  maxStoredBytes: number,
): StoredResponse.Storable => {
  if (response.status >= 400) return { _tag: "None" };
  const kind = StoredResponse.storable(response);
  return kind._tag === "Bytes" && (kind.body?.length ?? 0) > maxStoredBytes
    ? { _tag: "None" }
    : kind;
};

/** Runs the handler as it is. The middleware stores the response after. */
export const runPlain: Execution["run"] = ({ handler, maxStoredBytes }) =>
  Effect.map(
    Effect.exit(handler),
    Exit.match({
      onFailure: (cause) => ({ _tag: "Failed", cause }),
      onSuccess: (response) => ({
        _tag: "Returned",
        response,
        kind: classify(response, maxStoredBytes),
        stored: false,
      }),
    }),
  );
