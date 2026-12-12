/**
 * The handler of a claimed request in a SQL transaction, with its response
 * stored in the same transaction: `Idempotency.layerTransactional`.
 *
 * The claim is made before the transaction and commits on its own, so that a
 * request with the same key sees it and is answered `409` while the handler
 * runs. The transaction then holds the handler's writes and the stored
 * response, and they commit together or not at all.
 */
import { Cause, Effect, Exit, type Scope } from "effect";
import type { SecureRandom } from "effect/crypto";
import { SqlClient } from "effect/sql";
import { IdempotencyKeyInProgress } from "../IdempotencyError.ts";
import {
  classify,
  type Execution,
  type Outcome,
  type RunOptions,
} from "./execution.ts";
import * as sqlStore from "./sqlStore.ts";
import * as StoredResponse from "./storedResponse.ts";

/** What the transaction fails with to roll back once it has decided. */
const rolledBack: unique symbol = Symbol("effect-idempotency/rolledBack");

/**
 * The SQL store, on the client the handlers use, and a way to run a handler
 * in a transaction of that client.
 *
 * In the transaction, after the handler:
 *
 * - A failure, a defect or an error response rolls back, and the key is
 *   released.
 * - A response that cannot be stored there and then, because its body is a
 *   stream, a file or form data, or is over `maxStoredBytes`, rolls back and
 *   dies: the handler's writes are undone, so its success must not be sent.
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
  const { completeOwned, store } =
    yield* sqlStore.makeWithCompleteOwned(options);

  const run = <E, R>({
    claim,
    handler,
    maxStoredBytes,
    retention,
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
        if (response.status >= 400) {
          return yield* rollBack({
            _tag: "Returned",
            response,
            kind: { _tag: "None" },
            stored: false,
          });
        }
        const kind = classify(response, maxStoredBytes);
        if (kind._tag !== "Bytes") {
          return yield* rollBack({
            _tag: "Failed",
            cause: Cause.die(
              new Error(
                "effect-idempotency: Idempotency.layerTransactional cannot store this response, so its transaction was rolled back. It stores a body in memory of at most maxStoredBytes, and not a stream, a file or form data.",
              ),
            ),
          });
        }
        // On PostgreSQL, a statement of the handler that failed aborts the
        // transaction, even when the handler went on, and this write is the
        // first to find out.
        const owned = yield* completeOwned(
          claim,
          StoredResponse.make(response, kind.body),
          retention,
        ).pipe(
          Effect.mapError(
            (error) =>
              new Error(
                "effect-idempotency: Idempotency.layerTransactional could not store the response in the handler's transaction, so it was rolled back. On PostgreSQL, a statement that failed aborts the transaction even when the handler recovers from it: run such a statement in a nested sql.withTransaction, which makes it a savepoint.",
                { cause: error },
              ),
          ),
          Effect.orDie,
        );
        if (!owned) {
          yield* Effect.logWarning(
            "effect-idempotency: another request claimed the key before the transaction committed, so it was rolled back",
          );
          return yield* rollBack({
            _tag: "Failed",
            cause: Cause.fail(new IdempotencyKeyInProgress()),
          });
        }
        return { _tag: "Returned", response, kind, stored: true } as const;
      });

      return Effect.map(
        Effect.exit(Effect.orDie(sql.withTransaction(transaction))),
        Exit.match({
          onFailure: (cause) => decided ?? { _tag: "Failed", cause },
          onSuccess: (outcome) => outcome,
        }),
      );
    });

  return { store, run };
});
