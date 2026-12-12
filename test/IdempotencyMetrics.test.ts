/**
 * The metrics and spans the middleware records, through the whole `HttpApi`
 * pipeline. An API of its own lets each request pick what its handler does,
 * so each outcome is one request.
 */
import {
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Metric,
  Schema,
  Scope,
  Stream,
  Tracer,
} from "effect";
import { HttpEffect, HttpServer, HttpServerResponse } from "effect/http";
import {
  HttpApi,
  HttpApiBuilder,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiSchema,
  HttpApiTest,
} from "effect/http-api";
import { TestClock } from "effect/testing";
import {
  Idempotency,
  IdempotencyMetrics,
  IdempotencyStore,
} from "../src/index.ts";
import * as memoryStore from "../src/internal/memoryStore.ts";
import {
  describe,
  expect,
  it,
  type TestServices,
} from "./support/EffectTest.ts";

// What must never reach telemetry.
const secretKey = "key-7f3a9c";
const secretScope = "tenant-4b1e";

class Boom extends Schema.TaggedError<Boom>()("Boom", {}) {}

class MetricsIdempotency extends Idempotency.Service<MetricsIdempotency>()(
  "test/MetricsIdempotency",
) {}

/** What the handler does: one per outcome a test wants. */
const Respond = Schema.Literals([
  "ok",
  "fail",
  "die",
  "status",
  "form",
  "large",
  "stream",
  "streamLarge",
  "streamFail",
  "hold",
  "changed",
  "streamChanged",
  "streamHang",
]);

const Api = HttpApi.make("metrics-test").add(
  HttpApiGroup.make("main")
    .add(
      HttpApiEndpoint.post("run", "/run", {
        headers: Schema.Struct({
          "idempotency-key": Schema.optional(Schema.String),
        }),
        payload: Schema.Struct({
          respond: Respond,
          n: Schema.optional(Schema.Number),
        }),
        success: Schema.String.pipe(HttpApiSchema.asText()),
        error: Boom,
      }),
    )
    .middleware(MetricsIdempotency),
);

/** Holds a `hold` request until the test lets it go. */
class Gate extends Context.Service<
  Gate,
  {
    readonly entered: Deferred.Deferred<void>;
    readonly open: Deferred.Deferred<void>;
  }
>()("test/Gate") {
  static readonly layer = Layer.effect(
    Gate,
    Effect.all({ entered: Deferred.make<void>(), open: Deferred.make<void>() }),
  );
}

const text = (...chunks: ReadonlyArray<string>) =>
  Stream.encodeText(Stream.fromIterable(chunks));

/**
 * Registers a change to the response, as `HttpApiBuilder.securitySetCookie`
 * does, so the middleware stores it a second time.
 */
const markResponse = HttpEffect.appendPreResponseHandler((_request, response) =>
  Effect.succeed(HttpServerResponse.setHeader(response, "x-marked", "yes")),
);

const Handlers = HttpApiBuilder.group(
  Api,
  "main",
  Effect.fnUntraced(function* (handlers) {
    const gate = yield* Gate;
    return handlers.handle("run", ({ payload }) => {
      switch (payload.respond) {
        case "ok":
          return Effect.succeed("ok");
        case "fail":
          return Effect.fail(new Boom());
        case "die":
          return Effect.die(new Error("boom"));
        case "status":
          return Effect.succeed(
            HttpServerResponse.text("unavailable", { status: 503 }),
          );
        case "form":
          return Effect.succeed(HttpServerResponse.formData(new FormData()));
        case "large":
          return Effect.succeed("x".repeat(32));
        case "stream":
          return Effect.succeed(
            HttpServerResponse.stream(text("a", "b"), {
              contentType: "text/plain",
            }),
          );
        case "streamLarge":
          return Effect.succeed(
            HttpServerResponse.stream(text("x".repeat(32)), {
              contentType: "text/plain",
            }),
          );
        case "streamFail":
          return Effect.succeed(
            HttpServerResponse.stream(
              Stream.concat(text("a"), Stream.fail("the stream broke")),
              { contentType: "text/plain" },
            ),
          );
        case "changed":
          return Effect.as(markResponse, "ok");
        case "streamChanged":
          return Effect.as(
            markResponse,
            HttpServerResponse.stream(text("a", "b"), {
              contentType: "text/plain",
            }),
          );
        case "streamHang":
          return Effect.succeed(
            HttpServerResponse.stream(Stream.concat(text("a"), Stream.never), {
              contentType: "text/plain",
            }),
          );
        case "hold":
          return Effect.as(
            Effect.andThen(
              Deferred.succeed(gate.entered, undefined),
              Deferred.await(gate.open),
            ),
            "held",
          );
      }
    });
  }),
);

const environment = (
  store: Layer.Layer<IdempotencyStore.IdempotencyStore> = IdempotencyStore.layerMemory,
) =>
  Layer.mergeAll(
    Handlers.pipe(
      Layer.provideMerge(
        Idempotency.layer(MetricsIdempotency, {
          scope: Effect.succeed(secretScope),
          maxStoredBytes: 16,
          lockExpiry: "10 seconds",
        }).pipe(Layer.provide(store)),
      ),
      Layer.provideMerge(Gate.layer),
    ),
    HttpServer.layerServices,
  );

const client = HttpApiTest.groups(Api, ["main"]);

const storeFailure = Effect.fail(
  new IdempotencyStore.IdempotencyStoreError({ cause: "down" }),
);

/** The memory store, with the calls in `broken` replaced. */
const failing = (
  broken: Partial<IdempotencyStore.IdempotencyStore["Service"]>,
): Layer.Layer<IdempotencyStore.IdempotencyStore> =>
  Layer.effect(
    IdempotencyStore.IdempotencyStore,
    Effect.map(memoryStore.make, (store) => ({ ...store, ...broken })),
  );

/** Sends a request, with the key unless it is `null`, and its exit. */
const run = (
  respond: typeof Respond.Type,
  options?: { readonly key?: string | null; readonly n?: number },
) =>
  Effect.exit(
    Effect.flatMap(client, (api) =>
      api.main.run({
        headers: {
          "idempotency-key":
            options?.key === null ? undefined : (options?.key ?? secretKey),
        },
        payload: { respond, n: options?.n ?? 1 },
      }),
    ),
  );

/** The series of a metric, by the value of one attribute, from a snapshot. */
const seriesOf = (
  snapshots: ReadonlyArray<Metric.Metric.Snapshot>,
  id: string,
  attribute: string,
): Record<string, number> => {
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
};

const requests = Effect.map(Metric.snapshot, (snapshots) =>
  seriesOf(snapshots, "effect_idempotency_requests", "outcome"),
);
const responses = Effect.map(Metric.snapshot, (snapshots) =>
  seriesOf(snapshots, "effect_idempotency_responses", "outcome"),
);
const lockExpired = Effect.map(
  Metric.value(IdempotencyMetrics.lockExpired),
  (state) => state.count,
);
/** The count of store calls, as `operation/outcome`. */
const storeCalls = Effect.map(Metric.snapshot, (snapshots) => {
  const calls: Record<string, number> = {};
  for (const snapshot of snapshots) {
    if (
      snapshot.id !== "effect_idempotency_store_duration" ||
      snapshot.type !== "Histogram" ||
      snapshot.state.count === 0
    )
      continue;
    const label = `${snapshot.attributes?.["operation"]}/${snapshot.attributes?.["outcome"]}`;
    calls[label] = snapshot.state.count;
  }
  return calls;
});

const sum = (counts: Record<string, number>) =>
  Object.values(counts).reduce((total, count) => total + count, 0);

/**
 * Waits until every claimed request's response is counted: a streamed one is
 * counted when the middleware has read it, which can be just after the
 * client has.
 */
const settled = Effect.gen(function* () {
  for (let attempt = 0; attempt < 1000; attempt++) {
    const claimed = (yield* requests)["claimed"] ?? 0;
    if (sum(yield* responses) === claimed) return;
    yield* Effect.yieldNow;
  }
  throw new Error("The responses were not all counted");
});

/** Waits, a bounded number of times, until `read` satisfies `done`. */
const waitFor = <A>(read: Effect.Effect<A>, done: (value: A) => boolean) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 1000; attempt++) {
      if (done(yield* read)) return;
      yield* Effect.yieldNow;
    }
    throw new Error("The condition never held");
  });

/**
 * Runs a test against the API, with metrics of its own, and every span it
 * starts recorded.
 */
const test = <A, E>(
  label: string,
  self: (
    spans: ReadonlyArray<Tracer.NativeSpan>,
  ) => Effect.Effect<
    A,
    E,
    Layer.Success<ReturnType<typeof environment>> | TestServices | Scope.Scope
  >,
  store?: Layer.Layer<IdempotencyStore.IdempotencyStore>,
): void => {
  it.effect(label, () => {
    const spans: Array<Tracer.NativeSpan> = [];
    const tracer = Tracer.make({
      span: (options) => {
        const span = new Tracer.NativeSpan(options);
        spans.push(span);
        return span;
      },
    });
    return Effect.suspend(() => self(spans)).pipe(
      Effect.provide(environment(store)),
      Effect.withTracer(tracer),
      Effect.provideService(Metric.MetricRegistry, new Map()),
    );
  });
};

describe("IdempotencyMetrics requests", () => {
  test("counts each request once, by what the middleware did with it", () =>
    Effect.gen(function* () {
      const gate = yield* Gate;
      yield* run("ok", { key: null });
      yield* run("ok", { key: " " });
      yield* run("ok");
      yield* run("ok");
      yield* run("ok");
      yield* run("ok", { n: 2 });
      const held = yield* Effect.forkChild(run("hold", { key: "other" }));
      yield* Deferred.await(gate.entered);
      yield* run("hold", { key: "other" });
      yield* Deferred.succeed(gate.open, undefined);
      yield* Fiber.join(held);

      expect(yield* requests).toEqual({
        missing_key: 1,
        invalid_key: 1,
        claimed: 2,
        replayed: 2,
        mismatch: 1,
        in_progress: 1,
      });
      expect(yield* responses).toEqual({ stored: 2 });
    }));

  test(
    "counts a claim the store fails as a store error",
    () =>
      Effect.gen(function* () {
        expect((yield* run("ok"))._tag).toBe("Failure");
        expect(yield* requests).toEqual({ store_error: 1 });
        expect(yield* responses).toEqual({});
        expect(yield* storeCalls).toEqual({ "claim/failure": 1 });
      }),
    failing({ claim: () => storeFailure }),
  );
});

describe("IdempotencyMetrics responses", () => {
  test("counts why a response that is not streamed was not stored", () =>
    Effect.gen(function* () {
      for (const respond of [
        "ok",
        "fail",
        "die",
        "status",
        "form",
        "large",
      ] as const) {
        yield* run(respond, { key: respond });
      }
      expect(yield* requests).toEqual({ claimed: 6 });
      expect(yield* responses).toEqual({
        stored: 1,
        handler_failed: 2,
        error_status: 1,
        unstorable: 1,
        over_limit: 1,
      });
      // Every response but the stored one released its key.
      expect(yield* storeCalls).toEqual({
        "claim/success": 6,
        "complete/success": 1,
        "release/success": 5,
      });
    }));

  test("counts a streamed response once it has been read", () =>
    Effect.gen(function* () {
      for (const respond of ["stream", "streamLarge", "streamFail"] as const) {
        yield* run(respond, { key: respond });
      }
      yield* settled;
      expect(yield* requests).toEqual({ claimed: 3 });
      expect(yield* responses).toEqual({
        stored: 1,
        over_limit: 1,
        stream_failed: 1,
      });
      expect(yield* storeCalls).toEqual({
        "claim/success": 3,
        "complete/success": 1,
        "release/success": 2,
      });
    }));

  test("counts a replay of a streamed response as a replay", () =>
    Effect.gen(function* () {
      yield* run("stream");
      yield* settled;
      yield* run("stream");
      expect(yield* requests).toEqual({ claimed: 1, replayed: 1 });
      expect(yield* responses).toEqual({ stored: 1 });
    }));

  test(
    "counts a response the store fails to write as a store error",
    () =>
      Effect.gen(function* () {
        expect((yield* run("ok"))._tag).toBe("Success");
        expect(yield* responses).toEqual({ store_error: 1 });
        expect(yield* storeCalls).toEqual({
          "claim/success": 1,
          "complete/failure": 1,
        });
      }),
    failing({ complete: () => storeFailure }),
  );

  test(
    "counts a release the store fails",
    () =>
      Effect.gen(function* () {
        yield* run("fail");
        expect(yield* responses).toEqual({ handler_failed: 1 });
        expect(yield* storeCalls).toEqual({
          "claim/success": 1,
          "release/failure": 1,
        });
      }),
    failing({ release: () => storeFailure }),
  );
});

describe("IdempotencyMetrics lockExpired", () => {
  test("counts nothing for a request that finishes within its lock", () =>
    Effect.gen(function* () {
      yield* run("ok");
      expect(yield* lockExpired).toBe(0);
    }));

  test("counts a request that outlives its lock", () =>
    Effect.gen(function* () {
      const gate = yield* Gate;
      const held = yield* Effect.forkChild(run("hold"));
      yield* Deferred.await(gate.entered);
      yield* TestClock.adjust("10 seconds");
      yield* Deferred.succeed(gate.open, undefined);
      yield* Fiber.join(held);

      expect(yield* lockExpired).toBe(1);
      // Nobody took the key over, so the response is still stored.
      expect(yield* responses).toEqual({ stored: 1 });
    }));
});

describe("IdempotencyMetrics storeDuration", () => {
  test(
    "times each store call",
    () =>
      Effect.gen(function* () {
        const request = yield* Effect.forkChild(run("ok"));
        yield* TestClock.adjust("40 millis");
        yield* Fiber.join(request);
        const claims = yield* Metric.value(
          IdempotencyMetrics.storeDuration.pipe(
            Metric.withAttributes({ operation: "claim", outcome: "success" }),
          ),
        );
        expect(claims.count).toBe(1);
        expect(claims.sum).toBe(40);
      }),
    // A store whose claims take 40 milliseconds.
    Layer.effect(
      IdempotencyStore.IdempotencyStore,
      Effect.map(memoryStore.make, (store) => ({
        ...store,
        claim: (options) =>
          Effect.andThen(Effect.sleep("40 millis"), store.claim(options)),
      })),
    ),
  );
});

describe("IdempotencyMetrics spans", () => {
  test("traces each store call in a span of its own", (spans) =>
    Effect.gen(function* () {
      yield* run("fail");
      yield* run("ok");
      const names = spans
        .map((span) => span.name)
        .filter((name) => name.startsWith("IdempotencyStore."));
      expect(names).toEqual([
        IdempotencyMetrics.spanNames.claim,
        IdempotencyMetrics.spanNames.release,
        IdempotencyMetrics.spanNames.claim,
        IdempotencyMetrics.spanNames.complete,
      ]);
    }));

  test("sets the outcome on the span the request runs in", (spans) =>
    Effect.gen(function* () {
      yield* run("ok");
      yield* run("ok");
      // A streamed response's outcome is left off the span, which may have
      // ended by the time it is known.
      yield* run("stream", { key: "stream" });
      yield* settled;
      const outcomes = spans.flatMap((span) => {
        const outcome = span.attributes.get(
          IdempotencyMetrics.spanAttributes.outcome,
        );
        return outcome === undefined ? [] : [outcome];
      });
      expect(outcomes).toEqual(["claimed", "replayed", "claimed"]);
      const response = spans.flatMap((span) => {
        const outcome = span.attributes.get(
          IdempotencyMetrics.spanAttributes.response,
        );
        return outcome === undefined ? [] : [outcome];
      });
      expect(response).toEqual(["stored"]);
    }));

  test("puts no key or scope in a span or a metric", (spans) =>
    Effect.gen(function* () {
      for (const respond of ["ok", "ok", "fail", "stream", "large"] as const)
        yield* run(respond);
      yield* run("ok", { n: 2 });
      yield* settled;

      const recorded = JSON.stringify([
        spans.map((span) => ({
          name: span.name,
          attributes: [...span.attributes],
        })),
        (yield* Metric.snapshot).map((snapshot) => ({
          id: snapshot.id,
          attributes: snapshot.attributes,
        })),
      ]);
      expect(recorded).not.toContain(secretKey);
      expect(recorded).not.toContain(secretScope);
    }));
});

describe("IdempotencyMetrics changed responses", () => {
  test("counts a response stored again when it changes once", () =>
    Effect.gen(function* () {
      yield* run("changed", { key: "changed" });
      yield* run("streamChanged", { key: "streamChanged" });
      yield* settled;
      expect(yield* responses).toEqual({ stored: 2 });
      // The response that is not streamed is written before and after it
      // changes; the streamed one once it has ended.
      expect((yield* storeCalls)["complete/success"]).toBeGreaterThanOrEqual(3);
    }));
});

describe("IdempotencyMetrics abandoned streams", () => {
  test("counts a stream its client left, read until the lock expired", () =>
    Effect.gen(function* () {
      const client = yield* Effect.forkChild(run("streamHang"));
      yield* waitFor(requests, (counts) => counts["claimed"] === 1);
      yield* Fiber.interrupt(client);
      yield* TestClock.adjust("10 seconds");
      yield* settled;
      expect(yield* responses).toEqual({ stream_abandoned: 1 });
      expect(yield* lockExpired).toBe(1);
      expect(yield* storeCalls).toEqual({
        "claim/success": 1,
        "release/success": 1,
      });
    }));

  it.effect("counts a stream interrupted when the layer is released", () =>
    Effect.gen(function* () {
      const scope = yield* Scope.make();
      const context = yield* Layer.buildWithScope(environment(), scope);
      const client = yield* Effect.forkChild(
        Effect.provideContext(run("streamHang"), context),
      );
      yield* waitFor(requests, (counts) => counts["claimed"] === 1);
      yield* Scope.close(scope, Exit.void);
      yield* Fiber.await(client);
      yield* settled;
      expect(yield* responses).toEqual({ stream_failed: 1 });
    }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
  );
});
