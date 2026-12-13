import { Effect, Option, Schema } from "effect";
import type { SqlClient, SqlError } from "effect/sql";
import type { Statements } from "./sqlStore.ts";

/**
 * The key and its scope as one string of ASCII alone. JSON keeps the pair
 * apart whatever characters they hold, and every character past ASCII is
 * escaped, so the string is the same bytes in any character set a MySQL
 * connection can use.
 */
export const identity = (scope: string, key: string): string =>
  JSON.stringify([scope, key]).replace(
    /[\u0080-\uffff]/g,
    (character) =>
      `\\u${character.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );

/** How often a statement that lost a deadlock is tried again. */
const deadlockRetries = 10;

const Deleted = Schema.Struct({ affectedRows: Schema.Number });
const decodeDeleted = Schema.decodeUnknownEffect(Deleted);

/** The reply to a statement that returns no rows, as the client gives it. */
const Status = Schema.Struct({ serverStatus: Schema.Number });
const decodeStatus = Schema.decodeUnknownEffect(Status);

/** The flag of `serverStatus` set while the session is in a transaction. */
const inTransaction = 1;

/**
 * The statements of the store on MySQL, which has no `RETURNING` and pads
 * text with spaces when it compares it.
 *
 * - **The row's key** is the SHA-256 of {@link identity}, so it tells apart
 *   what a text column would not: `a` and `A` under a case-insensitive
 *   collation, `a` and `a ` under any `PAD SPACE` one, which includes
 *   `utf8mb4_bin`, and a scope too long for an index. The scope and the key
 *   are kept as well, for whoever reads the table.
 * - **A claim** is an upsert and a read of the row, in a transaction: the
 *   upsert locks the row, so nobody can change it before the read.
 * - **A deadlock**, which InnoDB ends by rolling back one of the
 *   transactions in it, is tried again when the transaction was the
 *   store's own. A sweep can deadlock with a claim or a completion on the
 *   index of `expires_at`: each locks its row, then writes the row's new
 *   expiry into a gap of the index the sweep has locked. A retry is safe,
 *   as every statement checks its conditions again.
 * - **Within the application's transaction** the statements run as they
 *   are, without a savepoint: a deadlock rolls back that whole transaction,
 *   savepoints and all, so the error is the application's to handle, and
 *   rolling back to a savepoint would fail. Nor can the store tell from
 *   Effect that MySQL ended the transaction: if the handler went on after
 *   such an error, every statement would commit on its own. So the store
 *   asks the server first, and dies if the transaction has ended, rather
 *   than store a response whose writes were rolled back.
 */
export const statements = (
  sql: SqlClient.SqlClient,
  name: string,
  indexName: string,
): Statements => {
  const table = sql(name);
  const id = (scope: string, key: string) =>
    sql`UNHEX(SHA2(${identity(scope, key)}, 256))`;

  /** Dies if MySQL has ended the transaction Effect still has open. */
  const stillOpen = sql`DO 0`.raw.pipe(
    Effect.flatMap(decodeStatus),
    Effect.orDie,
    Effect.flatMap(({ serverStatus }) =>
      (serverStatus & inTransaction) === 0
        ? Effect.die(
            new Error(
              "effect-idempotency: MySQL ended the application's transaction, as it does after a deadlock or a statement that defines a table, so the store did not write in it.",
            ),
          )
        : Effect.void,
    ),
  );

  /** Runs `self` in a transaction: the application's, or its own. */
  const atomically = <A, R>(
    self: Effect.Effect<A, SqlError.SqlError, R>,
  ): Effect.Effect<A, SqlError.SqlError, R> =>
    Effect.flatMap(Effect.serviceOption(sql.transactionService), (open) =>
      Option.isSome(open)
        ? Effect.andThen(stillOpen, self)
        : Effect.retry(sql.withTransaction(self), {
            times: deadlockRetries,
            while: (error) => error.reason._tag === "DeadlockError",
          }),
    );

  return {
    // `CREATE INDEX` has no `IF NOT EXISTS` on MySQL, so the index is made
    // with the table.
    create: sql`
      CREATE TABLE IF NOT EXISTS ${table} (
        id BINARY(32) NOT NULL,
        scope MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        idempotency_key VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        fingerprint MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        token VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        expires_at BIGINT NOT NULL,
        response LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
        PRIMARY KEY (id),
        INDEX ${sql(indexName)} (expires_at)
      ) ENGINE = InnoDB
    `,

    // MySQL assigns from left to right, and an assignment sees the columns
    // the ones before it changed. `expires_at` goes last, so that every
    // condition reads it as it was.
    claim: ({ expiresAt, fingerprint, key, now, scope, token }) => {
      const free = sql`expires_at <= ${now}`;
      return atomically(
        Effect.andThen(
          sql`
              INSERT INTO ${table}
                (id, scope, idempotency_key, fingerprint, token, expires_at, response)
              VALUES (
                ${id(scope, key)}, ${scope}, ${key}, ${fingerprint}, ${token},
                ${expiresAt}, NULL
              )
              ON DUPLICATE KEY UPDATE
                fingerprint = IF(${free}, ${fingerprint}, fingerprint),
                token = IF(${free}, ${token}, token),
                response = IF(${free}, NULL, response),
                expires_at = IF(${free}, ${expiresAt}, expires_at)
            `,
          sql`
            SELECT token, fingerprint, response FROM ${table}
            WHERE id = ${id(scope, key)}
            FOR UPDATE
          `,
        ),
      );
    },

    // The owned row is read, locked, before it is written: the number of
    // rows an update reports depends on the client's `FOUND_ROWS` flag, and
    // without it an update that changes nothing reports none.
    complete: (claim, response, expiresAt, now) => {
      const owned = sql`
        id = ${id(claim.scope, claim.key)} AND token = ${claim.token}
        AND (response IS NULL OR expires_at > ${now})
      `;
      return atomically(
        Effect.gen(function* () {
          const rows =
            yield* sql`SELECT 1 AS owned FROM ${table} WHERE ${owned} FOR UPDATE`;
          if (rows.length === 0) return false;
          yield* sql`
            UPDATE ${table}
            SET response = ${response}, expires_at = ${expiresAt}
            WHERE ${owned}
          `;
          return true;
        }),
      );
    },

    release: (claim) =>
      atomically(sql`
        DELETE FROM ${table}
        WHERE id = ${id(claim.scope, claim.key)} AND token = ${claim.token}
          AND response IS NULL
      `),

    // A delete reads each row as it is now, after waiting for whoever has it
    // locked, so a key claimed again in the meantime no longer matches.
    sweepBatch: (now, abandonedBefore, limit) =>
      atomically(
        sql`
          DELETE FROM ${table}
          WHERE expires_at <= ${now}
            AND (response IS NOT NULL OR expires_at <= ${abandonedBefore})
          LIMIT ${sql.literal(String(limit))}
        `.raw,
      ).pipe(
        Effect.flatMap((result) => Effect.orDie(decodeDeleted(result))),
        Effect.map((result) => result.affectedRows),
      ),
  };
};
