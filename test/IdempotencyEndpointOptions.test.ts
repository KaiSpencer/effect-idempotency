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
  Schema,
  type Scope,
} from "effect";
import { HttpEffect, HttpServer, HttpServerResponse } from "effect/http";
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
import { Idempotency, IdempotencyKey, IdempotencyStore } from "../src/index.ts";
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
});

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
    post("misconfigured").annotate(Idempotency.FingerprintHeaders, [
      "not a header",
    ]),
  )
  .annotate(Idempotency.Retention, "1 hour")
  .annotate(Idempotency.FingerprintHeaders, ["X-Tenant"])
  .middleware(OrderIdempotency);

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
      return handlers
        .handle("create", order)
        .handle("quick", order)
        .handle("optional", order)
        .handle("ephemeral", order)
        .handle("slow", order)
        .handle("bodied", order)
        .handle("empty", () => Effect.asVoid(run))
        .handle("refused", refused)
        .handle("refusedByDefault", refused)
        .handle("unavailable", refused)
        .handle("tooMany", refused)
        .handle("misconfigured", order);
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

const environment = Layer.mergeAll(
  handlers.pipe(
    Layer.provideMerge(
      Idempotency.layer(OrderIdempotency, {
        scope: Effect.succeed("everyone"),
        retention: "2 hours",
        lockExpiry: "10 seconds",
      }),
    ),
    Layer.provide(IdempotencyStore.layerMemory),
    Layer.provideMerge(Runs.layer),
  ),
  HttpServer.layerServices,
);

const client = HttpApiTest.groups(Api, ["orders", "plain"]);
type Client = Effect.Success<typeof client>;

type Headers = typeof headers.Type;

/** The request headers: the key `k1` unless told otherwise. */
const withKey = (options?: {
  key?: string | undefined;
  tenant?: string;
  trace?: string;
}): Headers => {
  const key = options !== undefined && "key" in options ? options.key : "k1";
  return {
    ...(key === undefined
      ? {}
      : { "idempotency-key": IdempotencyKey.IdempotencyKey.make(key) }),
    ...(options?.tenant === undefined ? {} : { "x-tenant": options.tenant }),
    ...(options?.trace === undefined ? {} : { "x-trace": options.trace }),
  };
};

type OrderEndpoint =
  | "create"
  | "quick"
  | "optional"
  | "ephemeral"
  | "slow"
  | "bodied"
  | "misconfigured";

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
  endpoint: "refused" | "refusedByDefault" | "unavailable" | "tooMany",
) =>
  Effect.flatMap(client, (api: Client) =>
    api.orders[endpoint]({
      headers: withKey(),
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

  test("dies on an endpoint whose annotation cannot be used, before the handler", () =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(call("misconfigured"));
      expect(exit._tag).toBe("Failure");
      expect(yield* count).toBe(0);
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
  it.effect("dies when an option cannot be used", () =>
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
