/**
 * `Idempotency.layerTransactional` through the whole `HttpApi` pipeline, on
 * every database of `support/sqlBackends.ts`: a handler that writes to the
 * database through the same `SqlClient`, and what becomes of its writes and
 * of the key when it succeeds, fails, cannot be stored, loses its key, or
 * meets other requests with the same key.
 *
 * PostgreSQL and MySQL run two statements at once. On SQLite a request that
 * arrives while a transaction is open waits for it to end.
 */
import {
  Cause,
  Context,
  Duration,
  Effect,
  Exit,
  Fiber,
  Latch,
  Layer,
  Metric,
  Queue,
  Schema,
  type Scope,
  Stream,
} from "effect";
import { Cookies, HttpServer, HttpServerResponse } from "effect/http";
import {
  HttpApi,
  HttpApiBuilder,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiSecurity,
  HttpApiTest,
} from "effect/http-api";
import { SqlClient } from "effect/sql";
import { TestClock } from "effect/testing";
import { Idempotency, IdempotencyKey } from "../src/index.ts";
import * as sqlStore from "../src/internal/sqlStore.ts";
import {
  describe,
  expect,
  it,
  type TestServices,
} from "./support/EffectTest.ts";
import {
  type Backend,
  backends,
  reportMissingSqlServers,
} from "./support/sqlBackends.ts";

class OrderIdempotency extends Idempotency.Service<OrderIdempotency>()(
  "test/OrderIdempotency",
) {}

class Declined extends Schema.TaggedError<Declined>()(
  "Declined",
  {},
  { httpApiStatus: 402 },
) {}

/** What the handler does once it has written its order. */
const Outcome = Schema.Literals([
  "succeed",
  "decline",
  "die",
  // Answers 402 with a response, not a failure.
  "answerError",
  // Answers 402 with a response without a body.
  "answerEmpty",
  "stream",
  // Sets a cookie as a change to the response made just before it is sent.
  "setCookie",
  // Takes the key away from the request, as a request that claimed it after
  // its lock expired would, from inside the transaction.
  "loseKey",
  // Moves the keys' table away, so that storing the response fails.
  "breakStore",
  // Breaks a deferred constraint, so that the commit fails.
  "failCommit",
  // Ends the transaction behind Effect's back, as MySQL does when a statement
  // loses a deadlock, and goes on to write after it.
  "endTransaction",
  // Recovers from a statement that fails, which it runs in a savepoint.
  "recover",
]);

const Order = Schema.Struct({ id: Schema.String });

const Api = HttpApi.make("orders-test").add(
  HttpApiGroup.make("orders")
    .add(
      HttpApiEndpoint.post("create", "/orders", {
        headers: Schema.Struct({
          // Optional, so that a test can leave it out where the layer
          // makes it so.
          "idempotency-key": Schema.optional(IdempotencyKey.FromHeader),
        }),
        payload: Schema.Struct({ id: Schema.String, outcome: Outcome }),
        success: Order,
        error: Declined,
      }),
    )
    .middleware(OrderIdempotency),
);

/**
 * Counts the handler's runs, and can hold each run, after its write, until
 * the test opens the gate.
 */
class Gate extends Context.Service<
  Gate,
  {
    readonly runs: Effect.Effect<number>;
    readonly enter: Effect.Effect<void>;
    /** Waits for the next run to be held at the gate. */
    readonly arrived: Effect.Effect<void>;
    readonly close: Effect.Effect<void>;
    readonly open: Effect.Effect<void>;
  }
>()("test/Gate") {
  static readonly layer = Layer.effect(
    Gate,
    Effect.gen(function* () {
      const latch = yield* Latch.make(true);
      const arrivals = yield* Queue.unbounded<void>();
      let runs = 0;
      return Gate.of({
        runs: Effect.sync(() => runs),
        enter: Effect.gen(function* () {
          runs += 1;
          if (!Latch.isOpen(latch)) yield* Queue.offer(arrivals, undefined);
          yield* latch.await;
        }),
        arrived: Queue.take(arrivals),
        close: Effect.asVoid(latch.close),
        open: Effect.asVoid(latch.open),
      });
    }),
  );
}

const lastOrder = HttpApiSecurity.apiKey({ in: "cookie", key: "last-order" });

const OrdersLive = HttpApiBuilder.group(
  Api,
  "orders",
  Effect.fnUntraced(function* (handlers) {
    const sql = yield* SqlClient.SqlClient;
    const gate = yield* Gate;
    return handlers.handle("create", ({ payload }) =>
      Effect.gen(function* () {
        yield* sql`INSERT INTO orders (id) VALUES (${payload.id})`;
        yield* gate.enter;
        switch (payload.outcome) {
          case "succeed":
            break;
          case "decline":
            return yield* new Declined();
          case "die":
            return yield* Effect.die(new Error("the handler died"));
          case "answerEmpty":
            return HttpServerResponse.empty({ status: 402 });
          case "answerError":
            return HttpServerResponse.text("refused", { status: 402 });
          case "stream":
            return HttpServerResponse.stream(
              Stream.encodeText(Stream.make(payload.id)),
            );
          case "setCookie":
            yield* HttpApiBuilder.securitySetCookie(lastOrder, payload.id);
            break;
          case "loseKey":
            yield* sql`UPDATE ${sql(sqlStore.defaultTable)} SET token = 'taken'`;
            break;
          case "breakStore":
            yield* sql`ALTER TABLE ${sql(sqlStore.defaultTable)} RENAME TO moved`;
            break;
          case "recover":
            yield* sql`INSERT INTO products (id) VALUES ('p')`;
            yield* sql
              .withTransaction(sql`INSERT INTO products (id) VALUES ('p')`)
              .pipe(Effect.catchTag("SqlError", () => Effect.void));
            break;
          case "endTransaction":
            yield* sql`ROLLBACK`;
            yield* sql`INSERT INTO orders (id) VALUES ('after')`;
            break;
          case "failCommit":
            yield* sql`INSERT INTO lines (product_id) VALUES ('no such product')`;
            break;
        }
        return { id: payload.id };
      }).pipe(Effect.catchTag("SqlError", Effect.die)),
    );
  }),
);

/**
 * The tables the handler writes to. An order id is not unique, so that two
 * runs with one request do not wait for each other. A line checks its
 * product when the transaction commits, and not before.
 */
const tables = Layer.effectDiscard(
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql.onDialectOrElse({
      sqlite: () => sql`PRAGMA foreign_keys = ON`,
      orElse: () => Effect.void,
    });
    yield* sql`CREATE TABLE orders (id TEXT NOT NULL)`;
    yield* sql.onDialectOrElse({
      // MySQL has no deferred constraint, so no commit there fails.
      mysql: () => sql`CREATE TABLE products (id VARCHAR(255) PRIMARY KEY)`,
      orElse: () =>
        Effect.andThen(
          sql`CREATE TABLE products (id TEXT PRIMARY KEY)`,
          sql`
            CREATE TABLE lines (
              product_id TEXT REFERENCES products (id)
                DEFERRABLE INITIALLY DEFERRED
            )
          `,
        ),
    });
  }).pipe(Effect.orDie),
);

/** The API on a database of its own, with the middleware on its client. */
const environment = (
  backend: Backend,
  options?: Partial<Idempotency.TransactionalOptions<never>>,
) =>
  Layer.unwrap(
    Effect.map(backend.database, (database) =>
      Layer.mergeAll(OrdersLive, HttpServer.layerServices).pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            Idempotency.layerTransactional(OrderIdempotency, {
              scope: Effect.succeed("tenant"),
              ...options,
            }),
            Gate.layer,
            tables,
          ),
        ),
        Layer.provideMerge(database),
      ),
    ),
  );

type Environment = Layer.Success<ReturnType<typeof environment>>;

/**
 * Sends an order with the key `k1` unless told otherwise, or without a key
 * when `key` is `null`.
 */
const create = (
  outcome: typeof Outcome.Type,
  options?: { readonly id?: string; readonly key?: string | null },
) =>
  Effect.gen(function* () {
    const api = yield* HttpApiTest.groups(Api, ["orders"]);
    const response = yield* api.orders.create({
      headers: {
        "idempotency-key":
          options?.key === null
            ? undefined
            : IdempotencyKey.IdempotencyKey.make(options?.key ?? "k1"),
      },
      payload: { id: options?.id ?? "order-1", outcome },
      responseMode: "response-only",
    });
    return {
      status: response.status,
      replayed: response.headers["idempotent-replayed"] === "true",
      cookies: Cookies.toSetCookieHeaders(response.cookies),
      body: yield* response.text,
    };
  }).pipe(Effect.orDie);

/**
 * The message of the defect a request dies with. The in-memory client hands
 * a defect to the caller, where a server would answer `500`.
 */
const dies = (
  outcome: typeof Outcome.Type,
  options?: { readonly id?: string; readonly key?: string | null },
) =>
  Effect.map(Effect.exit(create(outcome, options)), (exit) => {
    if (Exit.isSuccess(exit) || !Cause.hasDies(exit.cause)) {
      throw new Error(`Expected the request to die, got ${String(exit)}`);
    }
    const defect = Cause.squash(exit.cause);
    return defect instanceof Error ? defect.message : String(defect);
  });

const sql = Effect.map(SqlClient.SqlClient, (client) =>
  client.withoutTransforms(),
);

/** The ids of the orders that were committed. */
const orders = Effect.flatMap(sql, (client) =>
  Effect.map(
    client<{ id: string }>`SELECT id FROM orders ORDER BY id`,
    (rows) => rows.map((row) => row.id),
  ),
).pipe(Effect.orDie);

/** The keys in the store, and whether each has a stored response. */
const keys = Effect.flatMap(sql, (client) =>
  Effect.map(
    client<{ idempotency_key: string; response: string | null }>`
      SELECT idempotency_key, response
      FROM ${client(sqlStore.defaultTable)}
      ORDER BY idempotency_key`,
    (rows) =>
      rows.map((row) => ({
        key: row.idempotency_key,
        stored: row.response !== null,
      })),
  ),
).pipe(Effect.orDie);

/** A counter's series, by the value of `attribute`, leaving out zeros. */
const seriesOf = (id: string, attribute: string) =>
  Effect.map(Metric.snapshot, (snapshots) => {
    const counts: Record<string, number> = {};
    for (const snapshot of snapshots) {
      if (snapshot.id !== id) continue;
      const label = snapshot.attributes?.[attribute] ?? "";
      const value =
        snapshot.type === "Counter"
          ? Number(snapshot.state.count)
          : snapshot.type === "Histogram"
            ? snapshot.state.count
            : 0;
      if (value > 0) counts[label] = (counts[label] ?? 0) + value;
    }
    return counts;
  });

/** What became of each claimed request's response, as the metrics count. */
const responses = seriesOf("effect_idempotency_responses", "outcome");
const requests = seriesOf("effect_idempotency_requests", "outcome");
/** How many writes of a response were timed, by their outcome. */
const completions = Effect.map(Metric.snapshot, (snapshots) => {
  const counts: Record<string, number> = {};
  for (const snapshot of snapshots) {
    if (
      snapshot.id !== "effect_idempotency_store_duration" ||
      snapshot.attributes?.["operation"] !== "complete" ||
      snapshot.type !== "Histogram" ||
      snapshot.state.count === 0
    )
      continue;
    const outcome = snapshot.attributes["outcome"] ?? "";
    counts[outcome] = (counts[outcome] ?? 0) + snapshot.state.count;
  }
  return counts;
});

const runs = Effect.flatMap(Gate, (gate) => gate.runs);

/**
 * Holds every run at the gate until it is opened, or until the test ends: a
 * held run cannot be interrupted.
 */
const holdRuns = Effect.flatMap(Gate, (gate) =>
  Effect.acquireRelease(gate.close, () => gate.open),
);
const arrived = Effect.flatMap(Gate, (gate) => gate.arrived);
const openGate = Effect.flatMap(Gate, (gate) => gate.open);

reportMissingSqlServers();

for (const backend of backends) {
  const register =
    (tester: typeof it.effect | typeof it.effect.skip) =>
    <A, E>(
      label: string,
      self: () => Effect.Effect<A, E, Environment | TestServices | Scope.Scope>,
      options?: Partial<Idempotency.TransactionalOptions<never>>,
    ): void => {
      tester(
        label,
        () =>
          Effect.provide(
            Effect.suspend(self),
            environment(backend, options),
          ).pipe(
            // The metrics of this test alone.
            Effect.provideService(Metric.MetricRegistry, new Map()),
          ),
        backend.timeout,
      );
    };
  const test = register(it.effect);
  const skip = register(it.effect.skip);

  describe(`layerTransactional on ${backend.name}`, () => {
    test("commits the handler's writes with its response, and replays it", () =>
      Effect.gen(function* () {
        const first = yield* create("succeed");
        expect(first).toMatchObject({ status: 200, replayed: false });
        expect(yield* orders).toEqual(["order-1"]);
        expect(yield* keys).toEqual([{ key: "k1", stored: true }]);

        const retry = yield* create("succeed");
        expect(retry).toMatchObject({ status: 200, replayed: true });
        expect(retry.body).toBe(first.body);
        expect(yield* runs).toBe(1);
        expect(yield* orders).toEqual(["order-1"]);
        // Written once, in the transaction, and timed as `complete`.
        expect(yield* responses).toEqual({ stored: 1 });
        expect(yield* completions).toEqual({ success: 1 });
      }));

    test("rolls back the writes of a handler that fails, and releases the key", () =>
      Effect.gen(function* () {
        expect((yield* create("decline")).status).toBe(402);
        expect(yield* orders).toEqual([]);
        expect(yield* keys).toEqual([]);

        // The retry runs the handler again: nothing of the first run is left.
        expect((yield* create("decline")).status).toBe(402);
        expect(yield* runs).toBe(2);
        expect(yield* orders).toEqual([]);
        expect(yield* responses).toEqual({ handler_failed: 2 });
      }));

    test("rolls back the writes of a handler that dies", () =>
      Effect.gen(function* () {
        expect(yield* dies("die")).toBe("the handler died");
        expect(yield* orders).toEqual([]);
        expect(yield* keys).toEqual([]);
      }));

    test("rolls back the writes of a handler that answers with an error, and sends the answer", () =>
      Effect.gen(function* () {
        const answer = yield* create("answerError");
        expect(answer).toMatchObject({ status: 402, body: "refused" });
        expect(yield* orders).toEqual([]);
        expect(yield* keys).toEqual([]);
        expect(yield* responses).toEqual({ error_status: 1 });
      }));

    test("rolls back a success it cannot store, and fails instead of sending it", () =>
      Effect.gen(function* () {
        expect(yield* dies("stream")).toContain("cannot store this response");
        expect(yield* orders).toEqual([]);
        expect(yield* keys).toEqual([]);

        expect(yield* dies("stream")).toContain("cannot store this response");
        expect(yield* runs).toBe(2);
        expect(yield* responses).toEqual({ unstorable: 2 });
      }));

    test(
      "rolls back a success over maxStoredBytes",
      () =>
        Effect.gen(function* () {
          expect(yield* dies("succeed")).toContain(
            "cannot store this response",
          );
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({ over_limit: 1 });
        }),
      { maxStoredBytes: 4 },
    );

    test(
      "rolls back an error response over maxStoredBytes, and sends it",
      () =>
        Effect.gen(function* () {
          const answer = yield* create("answerError");
          expect(answer).toMatchObject({ status: 402, body: "refused" });
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({ over_limit: 1 });
        }),
      { maxStoredBytes: 4, storeStatus: (status) => status < 500 },
    );

    test(
      "rolls back an error response without a body, even one storeStatus stores",
      () =>
        Effect.gen(function* () {
          expect((yield* create("answerEmpty")).status).toBe(402);
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({ error_status: 1 });
        }),
      { storeStatus: (status) => status < 500 },
    );

    test(
      "rolls back every success under a retention of zero",
      () =>
        Effect.gen(function* () {
          expect(yield* dies("succeed")).toContain("retention");
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({ not_stored: 1 });
        }),
      { retention: 0 },
    );

    test(
      "rolls back a success when storeStatus throws, and sends an error response",
      () =>
        Effect.gen(function* () {
          expect(yield* dies("succeed")).toContain("storeStatus");
          const answer = yield* create("answerError", { key: "k2" });
          expect(answer).toMatchObject({ status: 402, body: "refused" });
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({
            not_stored: 1,
            error_status: 1,
          });
        }),
      {
        storeStatus: () => {
          throw new Error("storeStatus is broken");
        },
      },
    );

    test(
      "runs a request without a key, where the key is optional, outside a transaction",
      () =>
        Effect.gen(function* () {
          // Declined after its write: with no transaction, the write stays.
          expect((yield* create("decline", { key: null })).status).toBe(402);
          expect(yield* orders).toEqual(["order-1"]);
          expect(yield* keys).toEqual([]);
          expect(yield* requests).toEqual({ skipped: 1 });
          expect(yield* responses).toEqual({});
        }),
      { requireKey: false },
    );

    test(
      "commits an error response that storeStatus stores, with the handler's writes",
      () =>
        Effect.gen(function* () {
          const first = yield* create("answerError");
          expect(first).toMatchObject({ status: 402, body: "refused" });
          expect(yield* orders).toEqual(["order-1"]);
          expect(yield* keys).toEqual([{ key: "k1", stored: true }]);

          const retry = yield* create("answerError");
          expect(retry).toMatchObject({ status: 402, replayed: true });
          expect(yield* runs).toBe(1);
          expect(yield* responses).toEqual({ stored: 1 });
        }),
      { storeStatus: (status) => status < 500 },
    );

    test(
      "rolls back a success that storeStatus does not store, and fails instead of sending it",
      () =>
        Effect.gen(function* () {
          expect(yield* dies("succeed")).toContain("storeStatus");
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({ not_stored: 1 });
        }),
      { storeStatus: (status) => status !== 200 },
    );

    test(
      "rolls back a success it cannot store even when unstorableResponse is retain",
      () =>
        Effect.gen(function* () {
          expect(yield* dies("stream")).toContain("cannot store");
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
        }),
      { unstorableResponse: "retain" },
    );

    test("rolls back when the key is no longer the request's, and answers 409", () =>
      Effect.gen(function* () {
        expect((yield* create("loseKey")).status).toBe(409);
        expect(yield* orders).toEqual([]);
        // The rollback undid the change of owner too, and the key was
        // released.
        expect(yield* keys).toEqual([]);
        expect(yield* responses).toEqual({ rolled_back: 1 });
      }));

    // MySQL commits a transaction before it alters a table.
    (backend.name === "MySQL" ? skip : test)(
      "rolls back when the response cannot be stored, and releases the key",
      () =>
        Effect.gen(function* () {
          yield* dies("breakStore");
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);
          expect(yield* responses).toEqual({ rolled_back: 1 });
          expect(yield* completions).toEqual({ failure: 1 });

          expect((yield* create("succeed", { key: "k2" })).status).toBe(200);
          expect(yield* orders).toEqual(["order-1"]);
        }),
    );

    // MySQL has no deferred constraint to fail a commit with.
    (backend.name === "MySQL" ? skip : test)(
      "releases the key when the commit fails, with nothing of the run kept",
      () =>
        Effect.gen(function* () {
          yield* dies("failCommit");
          expect(yield* orders).toEqual([]);
          expect(yield* keys).toEqual([]);

          yield* dies("failCommit");
          expect(yield* runs).toBe(2);
          expect(yield* responses).toEqual({ rolled_back: 2 });
        }),
    );

    (backend.name === "MySQL" ? test : skip)(
      "stores nothing once MySQL has ended the transaction, and releases the key",
      () =>
        Effect.gen(function* () {
          expect(yield* dies("endTransaction")).toContain(
            "On MySQL, a deadlock ends the transaction",
          );
          // What ran after the transaction ended committed on its own: the
          // handler's to answer for. The response was not stored with it.
          expect(yield* orders).toEqual(["after"]);
          expect(yield* keys).toEqual([]);

          yield* dies("endTransaction");
          expect(yield* runs).toBe(2);
        }),
    );

    test("commits a handler that recovers from a failed statement in a savepoint", () =>
      Effect.gen(function* () {
        const first = yield* create("recover");
        expect(first.status).toBe(200);
        expect(yield* orders).toEqual(["order-1"]);
        expect(yield* keys).toEqual([{ key: "k1", stored: true }]);
      }));

    test("stores a change made to the response after the commit", () =>
      Effect.gen(function* () {
        const first = yield* create("setCookie");
        expect(first.status).toBe(200);
        expect(first.cookies).toHaveLength(1);
        expect(first.cookies[0]).toContain("last-order=order-1");

        const retry = yield* create("setCookie");
        expect(retry).toMatchObject({ status: 200, replayed: true });
        expect(retry.cookies).toEqual(first.cookies);
      }));

    test("runs the handler once for retries that arrive together", () =>
      Effect.gen(function* () {
        yield* holdRuns;
        const first = yield* Effect.forkChild(create("succeed"));
        yield* arrived;
        const retries = yield* Effect.forkChild(
          Effect.all(
            Array.from({ length: 4 }, () => create("succeed")),
            { concurrency: "unbounded" },
          ),
        );
        if (!backend.serial) {
          // The claim committed before the transaction began, so the
          // retries see it while the handler runs.
          const early = yield* Fiber.join(retries);
          expect(early.map((retry) => retry.status)).toEqual([
            409, 409, 409, 409,
          ]);
        }
        yield* openGate;
        const answer = yield* Fiber.join(first);
        expect(answer.status).toBe(200);
        if (backend.serial) {
          // The retries waited for the transaction, and found its response.
          for (const retry of yield* Fiber.join(retries)) {
            expect(retry).toMatchObject({ status: 200, replayed: true });
            expect(retry.body).toBe(answer.body);
          }
        }
        expect(yield* runs).toBe(1);
        expect(yield* orders).toEqual(["order-1"]);
        expect(yield* responses).toEqual({ stored: 1 });
      }));

    if (!backend.serial) {
      test(
        "keeps only the writes of the request that took the key after its lock expired",
        () =>
          Effect.gen(function* () {
            yield* holdRuns;
            const first = yield* Effect.forkChild(
              create("succeed", { id: "first" }),
            );
            yield* arrived;
            yield* TestClock.adjust(Duration.minutes(2));
            // The same key and request, from a client that retried late.
            const second = yield* Effect.forkChild(
              create("succeed", { id: "first" }),
            );
            yield* arrived;
            yield* openGate;

            expect((yield* Fiber.join(first)).status).toBe(409);
            const answer = yield* Fiber.join(second);
            expect(answer).toMatchObject({ status: 200, replayed: false });
            expect(yield* runs).toBe(2);
            expect(yield* orders).toEqual(["first"]);
            expect(yield* keys).toEqual([{ key: "k1", stored: true }]);
            expect(yield* responses).toEqual({ stored: 1, rolled_back: 1 });
            expect((yield* create("succeed", { id: "first" })).body).toBe(
              answer.body,
            );
          }),
        { lockExpiry: Duration.minutes(1) },
      );
    }
  });
}
