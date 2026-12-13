/**
 * The handler of a claimed request in a SQL transaction, with its response
 * stored in the same transaction: `Idempotency.layerTransactional`.
 *
 * The claim is made before the transaction and commits on its own, so that a
 * request with the same key sees it and is answered `409` while the handler
 * runs. The transaction then holds the handler's writes and the stored
 * response, and they commit together or not at all.
 */
import { Cause, Duration, Effect, Exit, type Scope } from "effect";
import type { SecureRandom } from "effect/crypto";
import { SqlClient } from "effect/sql";
import { IdempotencyKeyInProgress } from "../IdempotencyError.ts";
import type { ResponseOutcome } from "../IdempotencyMetrics.ts";
import {
  type Execution,
  type Outcome,
  type RunOptions,
  storesStatus,
} from "./execution.ts";
import * as sqlStore from "./sqlStore.ts";
import * as Telemetry from "./telemetry.ts";
import * as StoredResponse from "./storedResponse.ts";

/** What the transaction fails with to roll back once it has decided. */
const rolledBack: unique symbol = Symbol("effect-idempotency/rolledBack");

/**
 * The SQL store, on the client the handlers use, and a way to run a handler
 * in a transaction of that client.
 *
 * The transaction commits only with the response stored in it. After the
 * handler:
 *
 * - A failure or a defect rolls back, and the key is released.
 * - A response that is not stored rolls back, and the key is released: one
 *   the endpoint's `storeStatus` does not store, an error response without a
 *   body, any response under a retention of zero, and one whose body is a
 *   stream, a file or form data, or is over `maxStoredBytes`. A response of
 *   400 or above is still sent. A success is not: the handler's writes are
 *   undone, so the request dies instead. `unstorableResponse` does not apply.
 * - Otherwise the response is stored only if the claim is still this
 *   request's. If another request has taken the key since, its lock having
 *   expired, the transaction rolls back and the request fails with
 *   `IdempotencyKeyInProgress`: the other request's outcome is the key's.
 *
 * A failure to begin or commit the transaction, or to store the response,
 * dies, and the key is released. If a commit that failed did store the
 * response, the release leaves it alone.
 */
export const make = Effect.fnUntraced(function* (
  options?: sqlStore.Options,
): Effect.fn.Return<
  Execution,
  never,
  SqlClient.SqlClient | SecureRandom.SecureRandom | Scope.Scope
> {
  const sql = yield* SqlClient.SqlClient;
  const owned = yield* sqlStore.makeWithCompleteOwned(options);
  const store = owned.store;
  const completeOwned = Telemetry.instrumentCompleteOwned(owned.completeOwned);

  const run = <E, R>({
    claim,
    handler,
    settings,
  }: RunOptions<E, R>): Effect.Effect<
    Outcome<E | IdempotencyKeyInProgress>,
    never,
    R
  > =>
    Effect.suspend(() => {
      // What the transaction decided before it rolled back.
      let decided: Outcome<E | IdempotencyKeyInProgress> | undefined;
      const rollBack = (outcome: Outcome<E | IdempotencyKeyInProgress>) =>
        Effect.suspend(() => {
          decided = outcome;
          return Effect.fail(rolledBack);
        });

      const transaction = Effect.gen(function* () {
        const exit = yield* Effect.exit(handler);
        if (Exit.isFailure(exit)) {
          return yield* rollBack({ _tag: "Failed", cause: exit.cause });
        }
        const response = exit.value;
        /** Rolls back a response that is not stored, as the middleware would. */
        const notStored = (
          outcome: ResponseOutcome,
          why: string,
        ): Effect.Effect<never, typeof rolledBack> =>
          response.status >= 400
            ? rollBack({ _tag: "Discarded", response, outcome })
            : rollBack({
                _tag: "Failed",
                outcome,
                cause: Cause.die(
                  new Error(
                    `effect-idempotency: Idempotency.layerTransactional cannot store this response, so its transaction was rolled back: ${why}`,
                  ),
                ),
              });

        if (!(yield* storesStatus(settings, response.status))) {
          return yield* notStored(
            response.status >= 400 ? "error_status" : "not_stored",
            `storeStatus does not store the status ${response.status}.`,
          );
        }
        if (!Duration.isPositive(settings.retention)) {
          return yield* notStored("not_stored", "the retention is zero.");
        }
        const kind = StoredResponse.storable(response);
        if (kind._tag !== "Bytes") {
          return yield* notStored(
            "unstorable",
            "it stores a body in memory, and not a stream, a file or form data.",
          );
        }
        // Not told from the response Effect sends when the request fails
        // after the handler, as with `layer`.
        if (response.status >= 400 && kind.body === undefined) {
          return yield* notStored("error_status", "its body is empty.");
        }
        if ((kind.body?.length ?? 0) > settings.maxStoredBytes) {
          return yield* notStored(
            "over_limit",
            "its body is over maxStoredBytes.",
          );
        }
        const retention = settings.retention;
        // On PostgreSQL, a statement of the handler that failed aborts the
        // transaction, and on MySQL a deadlock ends it, even when the handler
        // went on: this write is the first to find out.
        const written = yield* Effect.exit(
          completeOwned(
            claim,
            StoredResponse.make(response, kind.body),
            retention,
          ),
        );
        if (Exit.isFailure(written)) {
          return yield* rollBack({
            _tag: "Failed",
            outcome: "rolled_back",
            cause: Cause.die(
              new Error(
                "effect-idempotency: Idempotency.layerTransactional could not store the response in the handler's transaction, so it was rolled back. On PostgreSQL, a statement that failed aborts the transaction even when the handler recovers from it: run such a statement in a nested sql.withTransaction, which makes it a savepoint. On MySQL, a deadlock ends the transaction: let its error fail the handler.",
                { cause: Cause.squash(written.cause) },
              ),
            ),
          });
        }
        const owned = written.value;
        if (!owned) {
          yield* Effect.logWarning(
            "effect-idempotency: another request claimed the key before the transaction committed, so it was rolled back",
          );
          return yield* rollBack({
            _tag: "Failed",
            outcome: "rolled_back",
            cause: Cause.fail(new IdempotencyKeyInProgress()),
          });
        }
        return { _tag: "Returned", response, stored: true } as const;
      });

      return Effect.map(
        Effect.exit(Effect.orDie(sql.withTransaction(transaction))),
        Exit.match({
          // Without a decision, the transaction itself failed to begin or
          // to commit, after a handler that succeeded.
          onFailure: (cause) =>
            decided ?? { _tag: "Failed", outcome: "rolled_back", cause },
          onSuccess: (outcome) => outcome,
        }),
      );
    });

  return { store, run };
});
