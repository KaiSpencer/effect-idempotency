/**
 * Settings an endpoint or a group gives with annotations, through the whole
 * `HttpApi` pipeline: which level wins, and what each setting does. The API
 * here is its own, so that each setting has an endpoint to itself; which
 * settings are picked is `test/internal/endpointOptions.test.ts`'s job.
 */
import {
  Context,
  Effect,
  Fiber,
  Latch,
  Layer,
  Metric,
  Schema,
  type Scope,
  Stream,
} from "effect";
import {
  HttpEffect,
  HttpServer,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";
import {
  HttpApi,
  HttpApiBuilder,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiMiddleware,
  HttpApiSchema,
  HttpApiTest,
  OpenApi,
} from "effect/http-api";
import { TestClock } from "effect/testing";
import {
  Idempotency,
  IdempotencyKey,
  IdempotencyMetrics,
  IdempotencyStore,
} from "../src/index.ts";
import {
  describe,
  expect,
  it,
  test as plainTest,
  type TestServices,
} from "./support/EffectTest.ts";

class OrderIdempotency extends Idempotency.Service<OrderIdempotency>()(
  "test/OrderIdempotency",
) {}

const headers = Schema.Struct({
  "idempotency-key": Schema.optional(IdempotencyKey.FromHeader),
  "x-tenant": Schema.optional(Schema.String),
  "x-trace": Schema.optional(Schema.String),
  "x-fail-after": Schema.optional(Schema.String),
});

class FailedAfter extends Schema.TaggedError<FailedAfter>()(
  "FailedAfter",
  {},
  { httpApiStatus: 401 },
) {}

/**
 * Runs outside the idempotency middleware, and with `x-fail-after` fails the
 * request after the handler has succeeded, as a client that leaves does.
 */
class FailAfter extends HttpApiMiddleware.Service<FailAfter>()(
  "test/FailAfter",
  { error: FailedAfter },
) {}

const FailAfterLive = Layer.succeed(FailAfter, (httpEffect) =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const response = yield* httpEffect;
    if (request.headers["x-fail-after"] !== undefined) {
      return yield* new FailedAfter();
    }
    return response;
  }),
);

const Order = Schema.Struct({ n: Schema.Number });
/** A refusal the handler answers as a success, with its own status. */
const Refused = (status: number) =>
  Schema.Struct({ n: Schema.Number, refused: Schema.Literal(true) }).pipe(
    HttpApiSchema.status(status),
  );

const post = <const Name extends string>(name: Name) =>
  HttpApiEndpoint.post(name, `/${name}`, { headers, success: Order });

const refusal = <const Name extends string>(name: Name, status: number) =>
  HttpApiEndpoint.post(name, `/${name}`, {
    headers,
    success: Refused(status),
  });

// The group sets a retention and a header for its endpoints; some endpoints
// set their own in its place.
const Orders = HttpApiGroup.make("orders")
  .add(
    post("create"),
    post("quick")
      .annotate(Idempotency.Retention, "1 minute")
      .annotate(Idempotency.FingerprintHeaders, []),
    post("optional").annotate(Idempotency.RequireKey, false),
    post("ephemeral").annotate(Idempotency.Retention, 0),
    post("slow").annotate(Idempotency.LockExpiry, "1 minute"),
    post("bodied").annotate(Idempotency.MaxStoredBytes, 0),
    post("retained")
      .annotate(Idempotency.MaxStoredBytes, 0)
      .annotate(Idempotency.UnstorableResponse, "retain"),
    HttpApiEndpoint.post("empty", "/empty", { headers }).annotate(
      Idempotency.MaxStoredBytes,
      0,
    ),
    refusal("refused", 422).annotate(
      Idempotency.StoreStatus,
      (status) => status < 500,
    ),
    refusal("refusedByDefault", 422),
    refusal("unavailable", 503).annotate(Idempotency.StoreStatus, () => true),
    refusal("tooMany", 429).annotate(Idempotency.StoreStatus, () => true),
    refusal("gone", 404).annotate(
      Idempotency.StoreStatus,
      (status) => status < 500,
    ),
    refusal("fragile", 422).annotate(Idempotency.StoreStatus, () => {
      throw new Error("the predicate is broken");
    }),
    refusal("streamed", 422).annotate(
      Idempotency.StoreStatus,
      (status) => status < 500,
    ),
  )
  .annotate(Idempotency.Retention, "1 hour")
  .annotate(Idempotency.FingerprintHeaders, ["X-Tenant"])
  .middleware(OrderIdempotency)
  .middleware(FailAfter);

// A group without annotations: the layer's options apply.
const Plain = HttpApiGroup.make("plain")
  .add(post("plain"))
  .middleware(OrderIdempotency);

const Api = HttpApi.make("endpoint-options").add(Orders).add(Plain);

/** Counts the handler's runs, and can hold them open. */
class Runs extends Context.Service<
  Runs,
  {
    /** Starts a run and returns its number, once it may finish. */
    readonly run: Effect.Effect<number>;
    readonly count: Effect.Effect<number>;
    readonly hold: Effect.Effect<void>;
    readonly resume: Effect.Effect<void>;
    /** Waits until a run is waiting on `hold`. */
    readonly held: Effect.Effect<void>;
  }
>()("test/Runs") {
  static readonly layer = Layer.effect(
    Runs,
    Effect.gen(function* () {
      const gate = yield* Latch.make(true);
      const held = yield* Latch.make(false);
      let count = 0;
      return Runs.of({
        run: Effect.gen(function* () {
          const n = ++count;
          if (!Latch.isOpen(gate)) yield* held.open;
          yield* gate.await;
          return n;
        }),
        count: Effect.sync(() => count),
        hold: Effect.andThen(held.close, gate.close),
        resume: Effect.asVoid(gate.open),
        held: held.await,
      });
    }),
  );
}

const handlers = Layer.mergeAll(
  HttpApiBuilder.group(
    Api,
    "orders",
    Effect.fnUntraced(function* (handlers) {
      const { run } = yield* Runs;
      const order = () => Effect.map(run, (n) => ({ n }));
      // A refusal registers a change to its response, as a cookie would be
      // set, which a replay must carry too.
      const refused = () =>
        Effect.gen(function* () {
          const n = yield* run;
          yield* HttpEffect.appendPreResponseHandler((_request, response) =>
            Effect.succeed(
              HttpServerResponse.setHeader(response, "x-run", String(n)),
            ),
          );
          return { n, refused: true as const };
        });
      return (
        handlers
          .handle("create", order)
          .handle("quick", order)
          .handle("optional", order)
          .handle("ephemeral", order)
          .handle("slow", order)
          .handle("bodied", order)
          .handle("retained", order)
          .handle("empty", () => Effect.asVoid(run))
          .handle("refused", refused)
          .handle("refusedByDefault", refused)
          .handle("unavailable", refused)
          .handle("tooMany", refused)
          .handle("fragile", refused)
          // A refusal without a body.
          .handle("gone", () =>
            Effect.as(run, HttpServerResponse.empty({ status: 404 })),
          )
          // A refusal whose body is a stream.
          .handle("streamed", () =>
            Effect.map(run, (n) =>
              HttpServerResponse.stream(
                Stream.encodeText(Stream.make("refused ", String(n))),
                { status: 422, contentType: "text/plain" },
              ),
            ),
          )
      );
    }),
  ),
  HttpApiBuilder.group(
    Api,
    "plain",
    Effect.fnUntraced(function* (handlers) {
      const { run } = yield* Runs;
      return handlers.handle("plain", () => Effect.map(run, (n) => ({ n })));
    }),
  ),
);

const environmentWith = (options?: Omit<Idempotency.Options<never>, "scope">) =>
  Layer.mergeAll(
    handlers.pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          Idempotency.layer(OrderIdempotency, {
            scope: Effect.succeed("everyone"),
            retention: "2 hours",
            lockExpiry: "10 seconds",
            ...options,
          }),
          FailAfterLive,
        ),
      ),
      Layer.provide(IdempotencyStore.layerMemory),
      Layer.provideMerge(Runs.layer),
    ),
    HttpServer.layerServices,
  );

const environment = environmentWith();

const client = HttpApiTest.groups(Api, ["orders", "plain"]);
type Client = Effect.Success<typeof client>;

type Headers = typeof headers.Type;

/** The request headers: the key `k1` unless told otherwise. */
const withKey = (options?: {
  key?: string | undefined;
  tenant?: string;
  trace?: string;
  failAfter?: boolean;
}): Headers => {
  const key = options !== undefined && "key" in options ? options.key : "k1";
  return {
    ...(key === undefined
      ? {}
      : { "idempotency-key": IdempotencyKey.IdempotencyKey.make(key) }),
    ...(options?.tenant === undefined ? {} : { "x-tenant": options.tenant }),
    ...(options?.trace === undefined ? {} : { "x-trace": options.trace }),
    ...(options?.failAfter === true ? { "x-fail-after": "1" } : {}),
  };
};

type OrderEndpoint =
  | "create"
  | "quick"
  | "optional"
  | "ephemeral"
  | "slow"
  | "bodied"
  | "retained";

/** Calls an endpoint that answers an `Order`, and returns its run number. */
const call = (
  endpoint: OrderEndpoint,
  options?: Parameters<typeof withKey>[0],
) =>
  Effect.flatMap(client, (api: Client) =>
    Effect.map(
      api.orders[endpoint]({ headers: withKey(options) }),
      (order) => order.n,
    ),
  );

const plain = (options?: Parameters<typeof withKey>[0]) =>
  Effect.flatMap(client, (api: Client) =>
    Effect.map(
      api.plain.plain({ headers: withKey(options) }),
      (order) => order.n,
    ),
  );

/** The raw response of a refusal endpoint. */
const refusalResponse = (
  endpoint:
    | "refused"
    | "refusedByDefault"
    | "unavailable"
    | "tooMany"
    | "gone"
    | "fragile"
    | "streamed",
  options?: Parameters<typeof withKey>[0],
) =>
  Effect.flatMap(client, (api: Client) =>
    api.orders[endpoint]({
      headers: withKey(options),
      responseMode: "response-only",
    }),
  );

const count = Effect.flatMap(Runs, (runs) => runs.count);

/** Holds runs until `resume`, or until the test ends. */
const holdRuns = Effect.flatMap(Runs, (runs) =>
  Effect.acquireRelease(runs.hold, () => runs.resume),
);

const test = <A, E>(
  label: string,
  self: () => Effect.Effect<
    A,
    E,
    Layer.Success<typeof environment> | TestServices | Scope.Scope
  >,
): void => {
  it.effect(label, () => Effect.provide(Effect.suspend(self), environment));
};

describe("Idempotency endpoint options: precedence", () => {
  test("uses the layer's retention where no annotation sets one", () =>
    Effect.gen(function* () {
      yield* plain();
      yield* TestClock.adjust("119 minutes");
      expect(yield* plain()).toBe(1);
      yield* TestClock.adjust("1 minute");
      expect(yield* plain()).toBe(2);
    }));

  test("uses the group's retention over the layer's", () =>
    Effect.gen(function* () {
      yield* call("create");
      yield* TestClock.adjust("59 minutes");
      expect(yield* call("create")).toBe(1);
      yield* TestClock.adjust("1 minute");
      expect(yield* call("create")).toBe(2);
    }));

  test("uses the endpoint's retention over the group's", () =>
    Effect.gen(function* () {
      yield* call("quick");
      yield* TestClock.adjust("59 seconds");
      expect(yield* call("quick")).toBe(1);
      yield* TestClock.adjust("1 second");
      expect(yield* call("quick")).toBe(2);
    }));

  test("uses the endpoint's lock expiry over the layer's", () =>
    Effect.gen(function* () {
      const runs = yield* Runs;
      yield* holdRuns;
      const first = yield* Effect.forkChild(call("slow"));
      yield* runs.held;

      // Past the layer's 10 seconds, the endpoint's minute still holds.
      yield* TestClock.adjust("59 seconds");
      expect((yield* Effect.flip(call("slow")))._tag).toBe(
        "IdempotencyKeyInProgress",
      );

      yield* TestClock.adjust("1 second");
      yield* runs.hold;
      const retry = yield* Effect.forkChild(call("slow"));
      yield* runs.held;
      expect(yield* count).toBe(2);
      yield* runs.resume;
      yield* Fiber.join(first);
      expect(yield* Fiber.join(retry)).toBe(2);
    }));

  test("uses the layer's lock expiry where no annotation sets one", () =>
    Effect.gen(function* () {
      const runs = yield* Runs;
      yield* holdRuns;
      const first = yield* Effect.forkChild(call("create"));
      yield* runs.held;

      yield* TestClock.adjust("9 seconds");
      expect((yield* Effect.flip(call("create")))._tag).toBe(
        "IdempotencyKeyInProgress",
      );
      yield* TestClock.adjust("1 second");
      yield* runs.hold;
      const retry = yield* Effect.forkChild(call("create"));
      yield* runs.held;
      expect(yield* count).toBe(2);
      yield* runs.resume;
      yield* Fiber.join(first);
      yield* Fiber.join(retry);
    }));
});

describe("Idempotency endpoint options: an optional key", () => {
  test("runs the handler for each request without a key, and stores nothing", () =>
    Effect.gen(function* () {
      expect(yield* call("optional", { key: undefined })).toBe(1);
      expect(yield* call("optional", { key: undefined })).toBe(2);
    }));

  test("still replays a request with a key", () =>
    Effect.gen(function* () {
      expect(yield* call("optional")).toBe(1);
      expect(yield* call("optional")).toBe(1);
      expect(yield* call("optional", { key: undefined })).toBe(2);
    }));

  test("is required where the annotation is not set", () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(call("create", { key: undefined }));
      expect(error._tag).toBe("IdempotencyKeyMissing");
      expect(yield* count).toBe(0);
    }));
});

describe("Idempotency endpoint options: fingerprint headers", () => {
  test("refuses a key reused with another value of a listed header", () =>
    Effect.gen(function* () {
      expect(yield* call("create", { tenant: "acme" })).toBe(1);
      expect(yield* call("create", { tenant: "acme" })).toBe(1);
      const error = yield* Effect.flip(call("create", { tenant: "globex" }));
      expect(error._tag).toBe("IdempotencyKeyMismatch");
      expect(yield* count).toBe(1);
    }));

  test("refuses a key reused without a listed header it was sent with", () =>
    Effect.gen(function* () {
      yield* call("create", { tenant: "acme" });
      const error = yield* Effect.flip(call("create"));
      expect(error._tag).toBe("IdempotencyKeyMismatch");
    }));

  test("replays whatever a header that is not listed says", () =>
    Effect.gen(function* () {
      yield* call("create", { tenant: "acme", trace: "1" });
      expect(yield* call("create", { tenant: "acme", trace: "2" })).toBe(1);
    }));

  test("ignores the group's headers where the endpoint lists none", () =>
    Effect.gen(function* () {
      yield* call("quick", { tenant: "acme" });
      expect(yield* call("quick", { tenant: "globex" })).toBe(1);
    }));
});

describe("Idempotency endpoint options: zero", () => {
  test("a retention of zero stores nothing, so a retry runs again", () =>
    Effect.gen(function* () {
      expect(yield* call("ephemeral")).toBe(1);
      expect(yield* call("ephemeral")).toBe(2);
    }));

  test("a retention of zero still refuses a duplicate while the first runs", () =>
    Effect.gen(function* () {
      const runs = yield* Runs;
      yield* holdRuns;
      const first = yield* Effect.forkChild(call("ephemeral"));
      yield* runs.held;
      expect((yield* Effect.flip(call("ephemeral")))._tag).toBe(
        "IdempotencyKeyInProgress",
      );
      yield* runs.resume;
      expect(yield* Fiber.join(first)).toBe(1);
    }));

  test("a size limit of zero does not store a body", () =>
    Effect.gen(function* () {
      expect(yield* call("bodied")).toBe(1);
      expect(yield* call("bodied")).toBe(2);
    }));

  test("a size limit of zero stores a response without a body", () =>
    Effect.gen(function* () {
      const api = yield* client;
      yield* api.orders.empty({ headers: withKey() });
      yield* api.orders.empty({ headers: withKey() });
      expect(yield* count).toBe(1);
    }));
});

describe("Idempotency endpoint options: stored statuses", () => {
  test("stores and replays a status the endpoint allows, with its changes", () =>
    Effect.gen(function* () {
      const first = yield* refusalResponse("refused");
      expect(first.status).toBe(422);
      expect(first.headers["x-run"]).toBe("1");

      const replay = yield* refusalResponse("refused");
      expect(replay.status).toBe(422);
      expect(replay.headers["x-run"]).toBe("1");
      expect(replay.headers[Idempotency.replayedHeader]).toBe("true");
      expect(yield* replay.json).toEqual({ n: 1, refused: true });
      expect(yield* count).toBe(1);
    }));

  test("does not store a status of 400 or above by default", () =>
    Effect.gen(function* () {
      yield* refusalResponse("refusedByDefault");
      const retry = yield* refusalResponse("refusedByDefault");
      expect(retry.headers[Idempotency.replayedHeader]).toBeUndefined();
      expect(yield* count).toBe(2);
    }));

  for (const endpoint of ["unavailable", "tooMany"] as const) {
    test(`never stores ${endpoint}'s status, whatever the endpoint allows`, () =>
      Effect.gen(function* () {
        yield* refusalResponse(endpoint);
        const retry = yield* refusalResponse(endpoint);
        expect(retry.headers[Idempotency.replayedHeader]).toBeUndefined();
        expect(yield* count).toBe(2);
      }));
  }

  test("stores an allowed status with its changes when the request fails after the handler", () =>
    Effect.gen(function* () {
      const failed = yield* refusalResponse("refused", { failAfter: true });
      expect(failed.status).toBe(401);

      const replay = yield* refusalResponse("refused");
      expect(replay.status).toBe(422);
      expect(replay.headers[Idempotency.replayedHeader]).toBe("true");
      expect(replay.headers["x-run"]).toBe("1");
      expect(yield* count).toBe(1);
    }));

  test("does not store an error status without a body", () =>
    Effect.gen(function* () {
      expect((yield* refusalResponse("gone")).status).toBe(404);
      const retry = yield* refusalResponse("gone");
      expect(retry.status).toBe(404);
      expect(retry.headers[Idempotency.replayedHeader]).toBeUndefined();
      expect(yield* count).toBe(2);
    }));

  test("releases the key when the predicate throws, and sends the response", () =>
    Effect.gen(function* () {
      expect((yield* refusalResponse("fragile")).status).toBe(422);
      // Not `409`: the key was released, not left to its lock expiry.
      const retry = yield* refusalResponse("fragile");
      expect(retry.status).toBe(422);
      expect(retry.headers[Idempotency.replayedHeader]).toBeUndefined();
      expect(yield* count).toBe(2);
    }));

  test("stores an allowed status whose body is a stream once it has ended", () =>
    Effect.gen(function* () {
      const first = yield* refusalResponse("streamed");
      expect(first.status).toBe(422);
      expect(yield* first.text).toBe("refused 1");

      // The copy is stored once the middleware has read the stream to the
      // end, which can be just after the client has.
      const replay = yield* refusalResponse("streamed").pipe(
        Effect.repeat({ while: (response) => response.status === 409 }),
      );
      expect(replay.status).toBe(422);
      expect(replay.headers[Idempotency.replayedHeader]).toBe("true");
      expect(yield* replay.text).toBe("refused 1");
      expect(yield* count).toBe(1);
    }));
});

describe("Idempotency endpoint options in OpenAPI", () => {
  const spec = OpenApi.fromApi(Api) as unknown as {
    paths: Record<
      string,
      {
        post: {
          parameters: ReadonlyArray<{
            name: string;
            in: string;
            required?: boolean;
          }>;
        };
      }
    >;
  };

  plainTest(
    "documents an optional key as a header that is not required",
    () => {
      const key = spec.paths["/optional"]?.post.parameters.find(
        (parameter) => parameter.name === IdempotencyKey.headerName,
      );
      expect(key?.in).toBe("header");
      expect(key?.required ?? false).toBe(false);
    },
  );
});

describe("Idempotency layer options", () => {
  const withLayer = (options: Omit<Idempotency.Options<never>, "scope">) =>
    Effect.provide(environmentWith(options));

  it.effect("passes requireKey to the endpoints that do not set it", () =>
    Effect.gen(function* () {
      expect(yield* plain({ key: undefined })).toBe(1);
      expect(yield* plain({ key: undefined })).toBe(2);
      // An endpoint's own annotation still wins.
      expect(yield* call("quick", { key: undefined })).toBe(3);
    }).pipe(withLayer({ requireKey: false })),
  );

  it.effect(
    "passes fingerprintHeaders to the endpoints that do not set it",
    () =>
      Effect.gen(function* () {
        yield* plain({ trace: "1" });
        const error = yield* Effect.flip(plain({ trace: "2" }));
        expect(error._tag).toBe("IdempotencyKeyMismatch");
      }).pipe(withLayer({ fingerprintHeaders: ["x-trace"] })),
  );

  it.effect("passes storeStatus to the endpoints that do not set it", () =>
    Effect.gen(function* () {
      yield* refusalResponse("refusedByDefault");
      const replay = yield* refusalResponse("refusedByDefault");
      expect(replay.headers[Idempotency.replayedHeader]).toBe("true");
      expect(yield* count).toBe(1);
    }).pipe(withLayer({ storeStatus: (status) => status === 422 })),
  );

  it.effect("fails to build when an option cannot be used", () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(
        Layer.build(
          Idempotency.layer(OrderIdempotency, {
            scope: Effect.succeed("everyone"),
            fingerprintHeaders: ["x tenant"],
          }).pipe(Layer.provide(IdempotencyStore.layerMemory)),
        ),
      );
      expect(exit._tag).toBe("Failure");
    }),
  );
});

describe("Idempotency endpoint options that cannot be used", () => {
  const Broken = HttpApiGroup.make("broken")
    .add(
      post("broken").annotate(Idempotency.FingerprintHeaders, ["not a header"]),
    )
    .middleware(OrderIdempotency);
  const BrokenApi = HttpApi.make("broken").add(Broken);

  it.effect(
    "fail the server's start, naming the endpoint and the setting",
    () =>
      Effect.gen(function* () {
        const exit = yield* Effect.exit(
          HttpApiTest.groups(BrokenApi, ["broken"]).pipe(
            Effect.provide(
              Layer.mergeAll(
                HttpApiBuilder.group(BrokenApi, "broken", (handlers) =>
                  handlers.handle("broken", () => Effect.succeed({ n: 0 })),
                ).pipe(
                  Layer.provideMerge(
                    Idempotency.layer(OrderIdempotency, {
                      scope: Effect.succeed("everyone"),
                    }).pipe(Layer.provide(IdempotencyStore.layerMemory)),
                  ),
                ),
                HttpServer.layerServices,
              ),
            ),
          ),
        );
        expect(exit._tag).toBe("Failure");
        expect(String(exit)).toContain(
          "the endpoint broken.broken: fingerprintHeaders",
        );
      }),
  );
});

describe("Idempotency endpoint options with unstorable responses", () => {
  test("keeps the key of a response an endpoint cannot store, when it says so", () =>
    Effect.gen(function* () {
      expect(yield* call("retained")).toBe(1);
      const error = yield* Effect.flip(call("retained"));
      expect(error._tag).toBe("IdempotencyKeyResponseUnavailable");
      expect(yield* count).toBe(1);
    }));

  it.effect("releases a status the endpoint refuses, even under retain", () =>
    Effect.gen(function* () {
      yield* refusalResponse("refusedByDefault");
      const retry = yield* refusalResponse("refusedByDefault");
      expect(retry.status).toBe(422);
      expect(retry.headers[Idempotency.replayedHeader]).toBeUndefined();
      expect(yield* count).toBe(2);
      // A success over the size limit is still retained, from the layer.
      yield* call("bodied");
      expect((yield* Effect.flip(call("bodied")))._tag).toBe(
        "IdempotencyKeyResponseUnavailable",
      );
    }).pipe(Effect.provide(environmentWith({ unstorableResponse: "retain" }))),
  );
});

describe("Idempotency endpoint options in the metrics", () => {
  const outcome = (metric: typeof IdempotencyMetrics.requests, value: string) =>
    Effect.map(
      Metric.value(metric.pipe(Metric.withAttributes({ outcome: value }))),
      (state) => Number(state.count),
    );

  const test = <A, E>(
    label: string,
    self: () => Effect.Effect<
      A,
      E,
      Layer.Success<typeof environment> | TestServices | Scope.Scope
    >,
  ): void => {
    it.effect(label, () =>
      Effect.suspend(self).pipe(
        Effect.provide(environment),
        Effect.provideService(Metric.MetricRegistry, new Map()),
      ),
    );
  };

  test("counts a request without an optional key as skipped", () =>
    Effect.gen(function* () {
      yield* call("optional", { key: undefined });
      yield* Effect.ignore(call("create", { key: undefined }));
      expect(yield* outcome(IdempotencyMetrics.requests, "skipped")).toBe(1);
      expect(yield* outcome(IdempotencyMetrics.requests, "missing_key")).toBe(
        1,
      );
      expect(yield* outcome(IdempotencyMetrics.requests, "claimed")).toBe(0);
    }));

  test("counts a response kept for no time as not stored", () =>
    Effect.gen(function* () {
      yield* call("ephemeral");
      expect(yield* outcome(IdempotencyMetrics.responses, "not_stored")).toBe(
        1,
      );
      expect(yield* outcome(IdempotencyMetrics.responses, "stored")).toBe(0);
    }));

  test("counts an allowed error status as stored, and a refused one as an error status", () =>
    Effect.gen(function* () {
      yield* refusalResponse("refused");
      yield* refusalResponse("gone", { key: "k2" });
      expect(yield* outcome(IdempotencyMetrics.responses, "stored")).toBe(1);
      expect(yield* outcome(IdempotencyMetrics.responses, "error_status")).toBe(
        1,
      );
    }));
});
