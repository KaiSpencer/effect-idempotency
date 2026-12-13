import { Clock, Duration, Effect, Schedule, Schema, type Scope } from "effect";
import { SecureRandom } from "effect/crypto";
import { SqlClient, type SqlError } from "effect/sql";
import {
  type Claim,
  type ClaimResult,
  Fingerprint,
  type IdempotencyStore,
  IdempotencyStoreError,
  StoredResponse,
} from "../IdempotencyStore.ts";
import * as mysqlStore from "./mysqlStore.ts";

/** The options of `IdempotencyStore.layerSql`. */
export interface Options {
  /**
   * The table the keys are kept in, created if it does not exist. One name,
   * without a schema and so without a dot, of at most 48 bytes. Defaults to
   * `effect_idempotency`.
   */
  readonly table?: string | undefined;
}

/**
 * Stores the response of a claim, as `complete` does, and says whether it
 * did: `false` when the claim is void, because another request has claimed
 * the key since, or it has been released or swept.
 */
export type CompleteOwned = (
  claim: Claim,
  response: StoredResponse,
  retention: Duration.Duration,
) => Effect.Effect<boolean, IdempotencyStoreError>;

/** The table used when none is named. */
export const defaultTable = "effect_idempotency";

/** How often the store deletes the rows nobody will read again. */
export const sweepInterval = Duration.minutes(5);

/** How many rows one statement of a sweep deletes at most. */
export const sweepBatchSize = 1000;

/**
 * How long a claim that never finished is kept after its lock expired. Its
 * request may still be running and complete it, so it is not deleted with the
 * lock. A process that died leaves such a row behind for good, so it is not
 * kept for ever either.
 */
export const abandonedAfter = Duration.hours(24);

/**
 * A time as the `expires_at` column holds it: whole milliseconds since the
 * epoch. An infinite duration ends at the largest one a `number` can count
 * to, some 285,000 years from now. It is a `bigint` because that is what the
 * Postgres client sends for a `BIGINT`.
 */
const time = (millis: number): bigint =>
  BigInt(Math.min(Math.ceil(millis), Number.MAX_SAFE_INTEGER));

const fail = (cause: unknown) => new IdempotencyStoreError({ cause });

const indexSuffix = "_expires_at_idx";

/**
 * The statements of the store in one dialect. Times are as the `expires_at`
 * column holds them, and a response is its JSON.
 */
export interface Statements {
  /** Creates the table and its index if they do not exist. */
  readonly create: Effect.Effect<unknown, SqlError.SqlError>;
  /**
   * Writes the claim where the key is free and leaves the row as it was
   * where not, atomically, and returns the row as it is then: its `token`,
   * `fingerprint` and `response`.
   */
  readonly claim: (claim: {
    readonly scope: string;
    readonly key: string;
    readonly fingerprint: string;
    readonly token: string;
    readonly expiresAt: bigint;
    readonly now: bigint;
  }) => Effect.Effect<unknown, SqlError.SqlError>;
  /**
   * Stores the response where the claim still owns the row, and the row's
   * response, if it has one, has not expired. Says whether it did.
   */
  readonly complete: (
    claim: Claim,
    response: string,
    expiresAt: bigint,
    now: bigint,
  ) => Effect.Effect<boolean, SqlError.SqlError>;
  /** Deletes the row where the claim owns it and it has no response. */
  readonly release: (claim: Claim) => Effect.Effect<unknown, SqlError.SqlError>;
  /**
   * Deletes at most `limit` of the rows whose response expired by `now`, or
   * whose claim expired by `abandonedBefore`, and returns how many.
   */
  readonly sweepBatch: (
    now: bigint,
    abandonedBefore: bigint,
    limit: number,
  ) => Effect.Effect<number, SqlError.SqlError>;
}

/** The longest name PostgreSQL keeps whole. It cuts off the rest. */
const maxIdentifierBytes = 63;

/** The length of `text` in UTF-8, without a `TextEncoder`, which is not ES2022. */
const utf8Length = (text: string): number => {
  let bytes = 0;
  for (const character of text) {
    const point = character.codePointAt(0) ?? 0;
    bytes += point < 0x80 ? 1 : point < 0x800 ? 2 : point < 0x10000 ? 3 : 4;
  }
  return bytes;
};

/**
 * Why `name` cannot be the table, if it cannot.
 *
 * - `sql("a.b")` is the table `b` in the schema `a`, and an index cannot be
 *   named with a schema, so the table would be made and the index refused.
 * - PostgreSQL cuts a name off at 63 bytes. The index of a longer table name
 *   would get the name of the table itself, and `IF NOT EXISTS` would then
 *   skip it without a word.
 */
export const refuseTable = (name: string): string | undefined => {
  if (name === "") return "it is empty";
  if (name.includes(".")) {
    return "it has a dot, and a table in another schema is not supported";
  }
  const most = maxIdentifierBytes - indexSuffix.length;
  if (utf8Length(name) > most) return `it is longer than ${most} bytes`;
  return undefined;
};

/**
 * The statements of PostgreSQL and SQLite, written once for both: an upsert
 * with `RETURNING` and a row value on the left of `IN`.
 */
const standardStatements = (
  sql: SqlClient.SqlClient,
  name: string,
): Statements => {
  const table = sql(name);
  const owned = (claim: Claim) =>
    sql`scope = ${claim.scope} AND idempotency_key = ${claim.key} AND token = ${claim.token}`;
  return {
    create: sql`
      CREATE TABLE IF NOT EXISTS ${table} (
        scope TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        token TEXT NOT NULL,
        expires_at BIGINT NOT NULL,
        response TEXT,
        PRIMARY KEY (scope, idempotency_key)
      )
    `.pipe(
      Effect.andThen(sql`
        CREATE INDEX IF NOT EXISTS ${sql(`${name}${indexSuffix}`)}
        ON ${table} (expires_at)
      `),
    ),

    /**
     * One statement, so that it is atomic without a transaction. It writes
     * the new claim where the key is free, which is where there is no row or
     * the row has expired, and otherwise writes the row back as it was.
     * Either way it returns the row, and the row carries this claim's token
     * only if this claim took the key.
     *
     * An insert that changed nothing where the key is held, followed by a
     * read of the row, would spare that write. But the row can be released
     * between the two, so it would have to try again, with no bound on how
     * often.
     */
    claim: ({ expiresAt, fingerprint, key, now, scope, token }) => {
      const free = sql`${table}.expires_at <= ${now}`;
      return sql`
        INSERT INTO ${table}
          (scope, idempotency_key, fingerprint, token, expires_at, response)
        VALUES (
          ${scope}, ${key}, ${fingerprint}, ${token}, ${expiresAt}, NULL
        )
        ON CONFLICT (scope, idempotency_key) DO UPDATE SET
          fingerprint = CASE WHEN ${free}
            THEN excluded.fingerprint ELSE ${table}.fingerprint END,
          token = CASE WHEN ${free}
            THEN excluded.token ELSE ${table}.token END,
          expires_at = CASE WHEN ${free}
            THEN excluded.expires_at ELSE ${table}.expires_at END,
          response = CASE WHEN ${free}
            THEN NULL ELSE ${table}.response END
        RETURNING token, fingerprint, response
      `;
    },

    complete: (claim, response, expiresAt, now) =>
      sql`
        UPDATE ${table}
        SET response = ${response}, expires_at = ${expiresAt}
        WHERE ${owned(claim)}
          AND (response IS NULL OR expires_at > ${now})
        RETURNING 1 AS stored
      `.pipe(Effect.map((rows) => rows.length > 0)),

    release: (claim) =>
      sql`DELETE FROM ${table} WHERE ${owned(claim)} AND response IS NULL`,

    /**
     * The condition is repeated outside the subquery. A key can be claimed
     * again between the subquery choosing its row and the delete reaching
     * it, and Postgres then checks the outer condition against the new row.
     */
    sweepBatch: (now, abandonedBefore, limit) => {
      const stale = sql`(
        (response IS NOT NULL AND expires_at <= ${now})
        OR expires_at <= ${abandonedBefore}
      )`;
      return sql`
        DELETE FROM ${table}
        WHERE (scope, idempotency_key) IN (
          SELECT scope, idempotency_key FROM ${table}
          WHERE ${stale}
          LIMIT ${sql.literal(String(limit))}
        ) AND ${stale}
        RETURNING 1 AS deleted
      `.pipe(Effect.map((rows) => rows.length));
    },
  };
};

/**
 * The store, and the sweep the layer runs on a schedule, which the tests run
 * by hand. The sweep returns how many rows it deleted.
 *
 * A row is the memory store's entry: `expires_at` is the lock expiry while
 * `response` is null and the retention expiry after.
 */
export const makeWithSweep = Effect.fnUntraced(function* (
  options?: Options,
): Effect.fn.Return<
  {
    readonly store: IdempotencyStore["Service"];
    readonly completeOwned: CompleteOwned;
    readonly sweep: Effect.Effect<number, IdempotencyStoreError>;
  },
  never,
  SqlClient.SqlClient | SecureRandom.SecureRandom
> {
  // The store's own column names must reach the database as written, whatever
  // the application has its client rename.
  const sql = (yield* SqlClient.SqlClient).withoutTransforms();
  const random = yield* SecureRandom.SecureRandom;
  const name = options?.table ?? defaultTable;
  const refused = refuseTable(name);
  if (refused !== undefined) {
    return yield* Effect.die(
      new Error(
        `effect-idempotency: IdempotencyStore.layerSql cannot use the table ${JSON.stringify(name)}: ${refused}`,
      ),
    );
  }

  const statements = yield* sql.onDialectOrElse({
    pg: () => Effect.succeed(standardStatements(sql, name)),
    sqlite: () => Effect.succeed(standardStatements(sql, name)),
    mysql: () =>
      Effect.succeed(mysqlStore.statements(sql, name, `${name}${indexSuffix}`)),
    orElse: () =>
      Effect.die(
        new Error(
          "effect-idempotency: IdempotencyStore.layerSql supports PostgreSQL, MySQL and SQLite",
        ),
      ),
  });

  // Tried again when it fails: of two servers that start at once on a
  // database without the table, PostgreSQL lets one create it and fails the
  // other, `IF NOT EXISTS` or not. By then the table is there.
  yield* statements.create.pipe(Effect.retry({ times: 3 }), Effect.orDie);

  // Built here and not at the top of the module: `IdempotencyStore.ts`
  // imports this file, so its schemas do not exist yet when this one loads.
  const Response = Schema.fromJsonString(Schema.toCodecJson(StoredResponse));
  const encodeResponse = Schema.encodeEffect(Response);
  const decodeRows = Schema.decodeUnknownEffect(
    Schema.Array(
      Schema.Struct({
        token: Schema.String,
        fingerprint: Fingerprint,
        response: Schema.NullOr(Response),
      }),
    ),
  );

  /**
   * The lock is counted from when the request asked, so the time the
   * statement waits for a connection is taken from `lockExpiry`.
   *
   * The row comes back with this claim's token only if this claim took the
   * key.
   */
  const claim: IdempotencyStore["Service"]["claim"] = Effect.fnUntraced(
    function* ({ fingerprint, key, lockExpiry, scope }) {
      const now = yield* Clock.currentTimeMillis;
      const token = yield* random.uuidV4();
      const rows = yield* statements
        .claim({
          scope,
          key,
          fingerprint,
          token,
          expiresAt: time(now + Duration.toMillis(lockExpiry)),
          now: time(now),
        })
        .pipe(Effect.flatMap(decodeRows));
      const row = rows[0];
      if (row === undefined) {
        return yield* Effect.fail(new Error("The claim returned no row"));
      }
      const result: ClaimResult =
        row.token === token
          ? { _tag: "Claimed", claim: { scope, key, token } }
          : row.response === null
            ? { _tag: "InProgress", fingerprint: row.fingerprint }
            : {
                _tag: "Completed",
                fingerprint: row.fingerprint,
                response: row.response,
              };
      return result;
    },
    Effect.mapError(fail),
  );

  /**
   * `complete`, which also says whether it stored the response: `false` when
   * the claim is void. Run in a transaction, the row stays locked until it
   * ends, so a request that would take the key waits for it.
   *
   * A response past its retention is gone, whether or not a sweep has
   * deleted its row yet, so a claim cannot bring it back.
   */
  const completeOwned: CompleteOwned = Effect.fnUntraced(function* (
    claim,
    response,
    retention,
  ) {
    const now = yield* Clock.currentTimeMillis;
    const json = yield* encodeResponse(response);
    return yield* statements.complete(
      claim,
      json,
      time(now + Duration.toMillis(retention)),
      time(now),
    );
  }, Effect.mapError(fail));
  const complete: IdempotencyStore["Service"]["complete"] = (
    claim,
    response,
    retention,
  ) => Effect.asVoid(completeOwned(claim, response, retention));

  const release: IdempotencyStore["Service"]["release"] = (claim) =>
    statements.release(claim).pipe(Effect.asVoid, Effect.mapError(fail));

  /**
   * Deletes the responses past their retention and the claims abandoned long
   * ago, a batch at a time so that no statement holds many rows locked.
   */
  const sweep = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const abandonedBefore = time(now - Duration.toMillis(abandonedAfter));
    let total = 0;
    let deleted = sweepBatchSize;
    while (deleted === sweepBatchSize) {
      deleted = yield* statements.sweepBatch(
        time(now),
        abandonedBefore,
        sweepBatchSize,
      );
      total += deleted;
    }
    return total;
  }).pipe(Effect.mapError(fail));

  return { store: { claim, complete, release }, completeOwned, sweep };
});

/**
 * The store and its `completeOwned`, sweeping on a schedule for as long as
 * the scope is open.
 */
export const makeWithCompleteOwned = Effect.fnUntraced(function* (
  options?: Options,
): Effect.fn.Return<
  {
    readonly store: IdempotencyStore["Service"];
    readonly completeOwned: CompleteOwned;
  },
  never,
  SqlClient.SqlClient | SecureRandom.SecureRandom | Scope.Scope
> {
  const { completeOwned, store, sweep } = yield* makeWithSweep(options);
  yield* sweep.pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning(
        "effect-idempotency: could not delete the expired keys",
        cause,
      ),
    ),
    Effect.repeat(Schedule.spaced(sweepInterval)),
    Effect.forkScoped,
  );
  return { store, completeOwned };
});

/** The store, sweeping on a schedule for as long as the scope is open. */
export const make = (options?: Options) =>
  Effect.map(makeWithCompleteOwned(options), ({ store }) => store);
