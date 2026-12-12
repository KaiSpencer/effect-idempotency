/**
 * `unstorableResponse`: what the middleware does with the key of a request
 * that succeeded with a response it does not store, through the whole
 * `HttpApi` pipeline with a typed client and no socket.
 *
 * Under `"release"`, the default, `Idempotency.test.ts` covers it: the key is
 * released and a retry runs the handler again.
 */
import {
  Duration,
  Effect,
  Fiber,
  Layer,
  Metric,
  Schema,
  type Scope,
} from "effect";
import { HttpServer, HttpServerResponse } from "effect/http";
import {
  HttpApi,
  HttpApiBuilder,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiSchema,
  HttpApiTest,
  OpenApi,
} from "effect/http-api";
import { TestClock } from "effect/testing";
import {
  Idempotency,
  IdempotencyError,
  IdempotencyKey,
  IdempotencyMetrics,
  IdempotencyStore,
} from "../src/index.ts";
import * as memoryStore from "../src/internal/memoryStore.ts";
import * as Payments from "./fixtures/Payments.ts";
import {
  describe,
  expect,
  it,
  test as plainTest,
  type TestServices,
} from "./support/EffectTest.ts";

type Options = Parameters<typeof Payments.layerWith>[0];

// `{"id":"pay_1","amount":5}` is 25 bytes, `receipt for pay_1` 17, so a limit
// of 16 stores neither.
const retain: Options = { unstorableResponse: "retain", maxStoredBytes: 16 };

const environment = (
  options: Options,
  store: Layer.Layer<IdempotencyStore.IdempotencyStore> = IdempotencyStore.layerMemory,
) =>
  Layer.mergeAll(
    Payments.layerWith(options).pipe(Layer.provide(store)),
    HttpServer.layerServices,
  );

const client = HttpApiTest.groups(Payments.Api, ["payments", "control"]);

const headers = {
  "x-user": "alice",
  "idempotency-key": IdempotencyKey.IdempotencyKey.make("k1"),
};

/** Creates a payment as `alice` with the key `k1`. */
const create = (amount: number) =>
  Effect.flatMap(client, (api) =>
    api.payments.create({ payload: { amount }, headers }),
  );

/** A receipt, which the handler streams, as `alice` with the key `k1`. */
const receipt = (amount: number) =>
  Effect.flatMap(client, (api) =>
    api.payments.receipt({ payload: { amount }, headers }),
  );

/** A retry once the stream before it has ended, which can be just after its client has. */
const onceSettled = <A, E extends { readonly _tag: string }, R>(
  self: Effect.Effect<A, E, R>,
) =>
  self.pipe(
    Effect.retry({
      while: (error) => error._tag === "IdempotencyKeyInProgress",
    }),
  );

const tag = <A, E extends { readonly _tag: string }, R>(
  self: Effect.Effect<A, E, R>,
) => Effect.map(Effect.flip(self), (error) => error._tag);

const charges = Effect.flatMap(Payments.Ledger, (ledger) => ledger.charges);

/** Makes charges wait until `resume`, or until the test ends. */
const holdCharges = Effect.flatMap(Payments.Ledger, (ledger) =>
  Effect.acquireRelease(ledger.hold, () => ledger.resume),
);

const test = <A, E>(
  label: string,
  self: () => Effect.Effect<
    A,
    E,
    Layer.Success<ReturnType<typeof environment>> | TestServices | Scope.Scope
  >,
  options: Options = retain,
): void => {
  it.effect(label, () =>
    Effect.provide(Effect.suspend(self), environment(options)),
  );
};

describe('Idempotency unstorableResponse: "retain"', () => {
  test("sends a response over the limit, and fails a retry without running the handler", () =>
    Effect.gen(function* () {
      expect(yield* create(5)).toEqual({ id: "pay_1", amount: 5 });
      const error = yield* Effect.flip(create(5));
      expect(error).toBeInstanceOf(
        IdempotencyError.IdempotencyKeyResponseUnavailable,
      );
      expect(error).toMatchObject({
        status: 410,
        type: "https://github.com/KaiSpencer/effect-idempotency#idempotency-key-response-unavailable",
      });
      expect(yield* tag(create(5))).toBe("IdempotencyKeyResponseUnavailable");
      expect(yield* charges).toBe(1);
    }));

  test(
    "still stores and replays a response within the limit",
    () =>
      Effect.gen(function* () {
        const first = yield* create(5);
        expect(yield* create(5)).toEqual(first);
        expect(yield* charges).toBe(1);
      }),
    { unstorableResponse: "retain" },
  );

  test("reports a different request first", () =>
    Effect.gen(function* () {
      yield* create(5);
      expect(yield* tag(create(6))).toBe("IdempotencyKeyMismatch");
      expect(yield* tag(create(5))).toBe("IdempotencyKeyResponseUnavailable");
    }));

  test("reports a request that is still running as in progress", () =>
    Effect.gen(function* () {
      const ledger = yield* Payments.Ledger;
      yield* holdCharges;
      const first = yield* Effect.forkChild(create(5));
      yield* ledger.held;
      expect(yield* tag(create(5))).toBe("IdempotencyKeyInProgress");

      yield* ledger.resume;
      expect((yield* Fiber.join(first)).id).toBe("pay_1");
      expect(yield* tag(create(5))).toBe("IdempotencyKeyResponseUnavailable");
    }));

  test(
    "keeps the key for the retention, then runs the handler again",
    () =>
      Effect.gen(function* () {
        yield* create(5);
        yield* TestClock.adjust("59 seconds");
        expect(yield* tag(create(5))).toBe("IdempotencyKeyResponseUnavailable");
        yield* TestClock.adjust("1 second");
        expect((yield* create(5)).id).toBe("pay_2");
      }),
    { ...retain, retention: "1 minute" },
  );

  test("still releases the key when the handler fails or dies", () =>
    Effect.gen(function* () {
      expect(yield* tag(create(-1))).toBe("Declined");
      expect(yield* tag(create(-1))).toBe("Declined");
      expect((yield* Effect.exit(create(0)))._tag).toBe("Failure");
      expect((yield* Effect.exit(create(0)))._tag).toBe("Failure");
      expect(yield* charges).toBe(4);
    }));

  test("reads a streamed response over the limit to the end, then fails a retry", () =>
    Effect.gen(function* () {
      expect(yield* receipt(5)).toBe("receipt for pay_1");
      expect(yield* tag(onceSettled(receipt(5)))).toBe(
        "IdempotencyKeyResponseUnavailable",
      );
      expect(yield* charges).toBe(1);
    }));

  test("releases the key of a streamed response that fails", () =>
    Effect.gen(function* () {
      expect((yield* Effect.exit(receipt(-1)))._tag).toBe("Failure");
      expect((yield* Effect.exit(onceSettled(receipt(-1))))._tag).toBe(
        "Failure",
      );
      expect(yield* charges).toBe(2);
    }));
});

describe('Idempotency unstorableResponse: "retain" with a stale claim', () => {
  // The handler of the first request outlives its lock, and another request
  // takes the key, then ends without a response, which frees it. The first
  // request's record must not land on the key it no longer holds.
  it.effect("records nothing for a claim another request took over", () =>
    Effect.gen(function* () {
      const service = yield* memoryStore.make;
      yield* Effect.gen(function* () {
        const ledger = yield* Payments.Ledger;
        yield* holdCharges;
        const first = yield* Effect.forkChild(create(5));
        yield* ledger.held;
        yield* TestClock.adjust("10 seconds");

        const successor = yield* service.claim({
          scope: "alice",
          key: IdempotencyKey.IdempotencyKey.make("k1"),
          fingerprint: IdempotencyStore.Fingerprint.make("other"),
          lockExpiry: Duration.minutes(5),
        });
        if (successor._tag !== "Claimed")
          return yield* Effect.die(new Error("The key was not taken over"));

        yield* ledger.resume;
        expect((yield* Fiber.join(first)).id).toBe("pay_1");
        yield* service.release(successor.claim);

        // Had the stale record landed, the release would have left it, and
        // this would be answered 422 for the successor's fingerprint.
        expect((yield* create(5)).id).toBe("pay_2");
      }).pipe(
        Effect.provide(
          environment(
            { ...retain, lockExpiry: "10 seconds" },
            Layer.succeed(IdempotencyStore.IdempotencyStore, service),
          ),
        ),
      );
    }),
  );
});

describe('Idempotency unstorableResponse: "retain" with a failing store', () => {
  it.effect(
    "sends the response when its record cannot be stored, and keeps the key claimed",
    () =>
      Effect.gen(function* () {
        expect((yield* create(5)).id).toBe("pay_1");
        expect(yield* tag(create(5))).toBe("IdempotencyKeyInProgress");
        expect(yield* charges).toBe(1);
      }).pipe(
        Effect.provide(
          environment(
            retain,
            Layer.effect(
              IdempotencyStore.IdempotencyStore,
              Effect.map(memoryStore.make, (store) => ({
                ...store,
                complete: () =>
                  Effect.fail(
                    new IdempotencyStore.IdempotencyStoreError({
                      cause: "down",
                    }),
                  ),
              })),
            ),
          ),
        ),
      ),
  );
});

describe("Idempotency unstorableResponse across deployments", () => {
  // One store, outliving the servers that share it in turn.
  const store = memoryStore.make.pipe(
    Effect.map((service) =>
      Layer.succeed(IdempotencyStore.IdempotencyStore, service),
    ),
  );

  it.effect(
    'answers a key kept under "retain" on a server with "release"',
    () =>
      Effect.gen(function* () {
        const shared = yield* store;
        yield* Effect.provide(create(5), environment(retain, shared));
        expect(
          yield* Effect.provide(
            Effect.zip(tag(create(5)), charges),
            environment({ maxStoredBytes: 16 }, shared),
          ),
        ).toEqual(["IdempotencyKeyResponseUnavailable", 0]);
      }),
  );

  // What a reader that does not know `notStored` finds in the record: the
  // problem a retry is answered with, as the middleware itself sends it.
  it.effect("keeps the 410 problem as the rest of the record", () =>
    Effect.gen(function* () {
      const service = yield* memoryStore.make;
      yield* Effect.provide(
        create(5),
        environment(
          retain,
          Layer.succeed(IdempotencyStore.IdempotencyStore, service),
        ),
      );
      const found = yield* service.claim({
        scope: "alice",
        key: IdempotencyKey.IdempotencyKey.make("k1"),
        fingerprint: IdempotencyStore.Fingerprint.make("any"),
        lockExpiry: Duration.minutes(5),
      });
      if (found._tag !== "Completed")
        return yield* Effect.die(new Error("The key was not kept"));
      const { notStored, ...earlier } = found.response;
      expect(notStored).toEqual({ status: 200, reason: "TooLarge" });
      expect(earlier.status).toBe(410);
      expect(earlier.headers["content-type"]).toBe("application/problem+json");
      expect(earlier.cookies).toEqual([]);
      expect(JSON.parse(new TextDecoder().decode(earlier.body))).toEqual({
        type: "https://github.com/KaiSpencer/effect-idempotency#idempotency-key-response-unavailable",
        status: 410,
        title:
          "The request with this Idempotency-Key succeeded, but its response was not stored.",
      });
    }),
  );
});

/**
 * An endpoint whose response body is not bytes in memory, which the
 * middleware never stores: a raw body, as a file is sent.
 */
class StatementIdempotency extends Idempotency.Service<StatementIdempotency>()(
  "test/StatementIdempotency",
) {}

const StatementsApi = HttpApi.make("statements").add(
  HttpApiGroup.make("statements")
    .add(
      HttpApiEndpoint.post("print", "/statements", {
        headers: Schema.Struct({
          "idempotency-key": IdempotencyKey.FromHeader,
        }),
        success: Schema.String.pipe(HttpApiSchema.asText()),
      }),
      // Answers 503 as a response, not as a failure, as `HttpApi` answers
      // some request errors.
      HttpApiEndpoint.post("busy", "/statements/busy", {
        headers: Schema.Struct({
          "idempotency-key": IdempotencyKey.FromHeader,
        }),
        success: Schema.String.pipe(HttpApiSchema.asText()),
      }),
    )
    .middleware(StatementIdempotency),
);

const statements = (unstorableResponse: "release" | "retain") => {
  let printed = 0;
  const handlers = HttpApiBuilder.group(StatementsApi, "statements", (h) =>
    h
      .handle("print", () =>
        Effect.sync(() =>
          HttpServerResponse.raw(`statement ${++printed}`, {
            contentType: "text/plain",
          }),
        ),
      )
      .handle("busy", () =>
        Effect.sync(() =>
          HttpServerResponse.text(`busy ${++printed}`, { status: 503 }),
        ),
      ),
  );
  return {
    printed: () => printed,
    layer: Layer.mergeAll(
      handlers.pipe(
        Layer.provideMerge(
          Idempotency.layer(StatementIdempotency, {
            scope: Effect.succeed("everyone"),
            unstorableResponse,
          }),
        ),
        Layer.provide(IdempotencyStore.layerMemory),
      ),
      HttpServer.layerServices,
    ),
  };
};

const print = Effect.flatMap(
  HttpApiTest.groups(StatementsApi, ["statements"]),
  (api) =>
    api.statements.print({
      headers: { "idempotency-key": IdempotencyKey.IdempotencyKey.make("k1") },
    }),
);

const busy = Effect.flatMap(
  HttpApiTest.groups(StatementsApi, ["statements"]),
  (api) =>
    api.statements.busy({
      headers: { "idempotency-key": IdempotencyKey.IdempotencyKey.make("k2") },
    }),
);

describe("Idempotency unstorableResponse with a body that is never stored", () => {
  it.effect("releases its key by default", () => {
    const { layer, printed } = statements("release");
    return Effect.gen(function* () {
      expect(yield* print).toBe("statement 1");
      expect(yield* print).toBe("statement 2");
      expect(printed()).toBe(2);
    }).pipe(Effect.provide(layer));
  });

  it.effect('keeps its key under "retain"', () => {
    const { layer, printed } = statements("retain");
    return Effect.gen(function* () {
      expect(yield* print).toBe("statement 1");
      expect(yield* tag(print)).toBe("IdempotencyKeyResponseUnavailable");
      expect(printed()).toBe(1);
    }).pipe(Effect.provide(layer));
  });

  it.effect('still releases the key of a 400 or above under "retain"', () => {
    const { layer, printed } = statements("retain");
    return Effect.gen(function* () {
      expect((yield* Effect.exit(busy))._tag).toBe("Failure");
      expect((yield* Effect.exit(busy))._tag).toBe("Failure");
      expect(printed()).toBe(2);
    }).pipe(Effect.provide(layer));
  });
});

describe("IdempotencyKeyResponseUnavailable in OpenAPI", () => {
  plainTest(
    "documents the 410 problem on every endpoint of the middleware",
    () => {
      const paths = (
        OpenApi.fromApi(Payments.Api) as unknown as {
          paths: Record<
            string,
            {
              post?: {
                responses: Record<string, { content: Record<string, unknown> }>;
              };
            }
          >;
        }
      ).paths;
      expect(
        Object.keys(paths["/payments"]?.post?.responses["410"]?.content ?? {}),
      ).toEqual(["application/problem+json"]);
      expect(paths["/control/hold"]?.post?.responses["410"]).toBeUndefined();
    },
  );
});

describe('Idempotency unstorableResponse: "retain" in IdempotencyMetrics', () => {
  /** The count of one series of a counter. */
  const count = (metric: typeof IdempotencyMetrics.requests, outcome: string) =>
    Effect.map(
      Metric.value(metric.pipe(Metric.withAttributes({ outcome }))),
      (state) => state.count,
    );
  const counts = Effect.all({
    retained: count(IdempotencyMetrics.responses, "over_limit_retained"),
    released: count(IdempotencyMetrics.responses, "over_limit"),
    storeError: count(IdempotencyMetrics.responses, "store_error"),
    unavailable: count(IdempotencyMetrics.requests, "unavailable"),
    claimed: count(IdempotencyMetrics.requests, "claimed"),
  });
  const streamCounts = Effect.all({
    retained: count(IdempotencyMetrics.responses, "over_limit_retained"),
    released: count(IdempotencyMetrics.responses, "over_limit"),
    abandoned: count(IdempotencyMetrics.responses, "stream_abandoned"),
    failed: count(IdempotencyMetrics.responses, "stream_failed"),
  });
  /** A test with metrics of its own, around the whole environment. */
  const measured = <A, E>(
    label: string,
    self: () => Effect.Effect<
      A,
      E,
      Layer.Success<ReturnType<typeof environment>> | TestServices | Scope.Scope
    >,
    options: Options = retain,
    store?: Layer.Layer<IdempotencyStore.IdempotencyStore>,
  ): void => {
    it.effect(label, () =>
      Effect.suspend(self).pipe(
        Effect.provide(environment(options, store)),
        Effect.provideService(Metric.MetricRegistry, new Map()),
      ),
    );
  };

  measured("counts a kept key once, and each retry it answers", () =>
    Effect.gen(function* () {
      yield* create(5);
      yield* Effect.flip(create(5));
      yield* Effect.flip(create(5));
      expect(yield* counts).toEqual({
        retained: 1,
        released: 0,
        storeError: 0,
        unavailable: 2,
        claimed: 1,
      });
    }),
  );

  measured("counts a streamed response it kept once the stream has ended", () =>
    Effect.gen(function* () {
      yield* receipt(5);
      yield* Effect.flip(onceSettled(receipt(5)));
      expect(yield* counts).toEqual({
        retained: 1,
        released: 0,
        storeError: 0,
        unavailable: 1,
        claimed: 1,
      });
    }),
  );

  measured(
    "counts a released key as before without the option",
    () =>
      Effect.gen(function* () {
        yield* create(5);
        yield* create(5);
        expect(yield* counts).toEqual({
          retained: 0,
          released: 2,
          storeError: 0,
          unavailable: 0,
          claimed: 2,
        });
      }),
    { maxStoredBytes: 16 },
  );

  measured(
    "counts a record the store fails to write as a store error",
    () =>
      Effect.gen(function* () {
        yield* create(5);
        expect(yield* counts).toEqual({
          retained: 0,
          released: 0,
          storeError: 1,
          unavailable: 0,
          claimed: 1,
        });
      }),
    retain,
    Layer.effect(
      IdempotencyStore.IdempotencyStore,
      Effect.map(memoryStore.make, (store) => ({
        ...store,
        complete: () =>
          Effect.fail(
            new IdempotencyStore.IdempotencyStoreError({ cause: "down" }),
          ),
      })),
    ),
  );

  // Over the limit from its first chunk, so without `onTooLarge` it would be
  // given up as soon as its client went, and counted `over_limit`.
  measured(
    "counts a stream nobody reads past the lock expiry as abandoned, and releases it",
    () =>
      Effect.gen(function* () {
        const ledger = yield* Payments.Ledger;
        yield* holdCharges;
        const first = yield* Effect.forkChild(receipt(5));
        yield* ledger.held;
        yield* Fiber.interrupt(first);
        yield* TestClock.adjust("5 minutes");
        yield* ledger.resume;
        expect(yield* streamCounts).toEqual({
          retained: 0,
          released: 0,
          abandoned: 1,
          failed: 0,
        });
        expect(yield* onceSettled(receipt(5))).toBe("receipt for pay_2");
      }),
    { unstorableResponse: "retain", maxStoredBytes: 10 },
  );

  measured(
    "counts a stream that fails past the limit as failed, and releases it",
    () =>
      Effect.gen(function* () {
        yield* Effect.exit(receipt(-1));
        yield* Effect.exit(onceSettled(receipt(-1)));
        expect(yield* streamCounts).toEqual({
          retained: 0,
          released: 0,
          abandoned: 0,
          failed: 2,
        });
        expect(yield* charges).toBe(2);
      }),
    { unstorableResponse: "retain", maxStoredBytes: 10 },
  );

  it.effect(
    "counts a file or form data body it kept as unstorable_retained",
    () => {
      const { layer } = statements("retain");
      return Effect.gen(function* () {
        yield* print;
        yield* Effect.flip(print);
        expect(
          yield* Effect.all({
            retained: count(
              IdempotencyMetrics.responses,
              "unstorable_retained",
            ),
            released: count(IdempotencyMetrics.responses, "unstorable"),
            unavailable: count(IdempotencyMetrics.requests, "unavailable"),
          }),
        ).toEqual({ retained: 1, released: 0, unavailable: 1 });
      }).pipe(
        Effect.provide(layer),
        Effect.provideService(Metric.MetricRegistry, new Map()),
      );
    },
  );
});
