/**
 * What only a store that servers share makes possible: a retry that reaches
 * another server than the first request did, or a server started later. A
 * store's test file passes a way to get a store that holds nothing, as a
 * layer whose every build is another server's client of it.
 */
import { Context, Effect, Fiber, Layer, type Scope } from "effect";
import { HttpClient } from "effect/http";
import type { IdempotencyStore } from "../../src/index.ts";
import { describe, expect, it } from "../support/EffectTest.ts";
import { serve } from "./bunServer.ts";
import { charges, chargesReach, create, hold, resume } from "./scenarios.ts";

/** Sends the request to the server the client points at. */
const on =
  (client: HttpClient.HttpClient) =>
  <A, E>(
    request: Effect.Effect<A, E, HttpClient.HttpClient | Scope.Scope>,
  ): Effect.Effect<A, E, Scope.Scope> =>
    Effect.provideService(request, HttpClient.HttpClient, client);

export const sharedStoreScenarios = (
  name: string,
  /**
   * A store that holds nothing, removed when the scope closes. Each build
   * of the layer is another client of it.
   */
  shared: Effect.Effect<
    Layer.Layer<IdempotencyStore.IdempotencyStore>,
    never,
    Scope.Scope
  >,
  /** The time limit of each test, in milliseconds. */
  timeout?: number,
): void => {
  /**
   * A way to start a server on one shared store. Every server has a client
   * of the store, and a ledger of its own, as two machines would.
   */
  const cluster = Effect.map(shared, (store) => ({
    start: Effect.map(Layer.build(serve(store)), (context) =>
      on(Context.get(context, HttpClient.HttpClient)),
    ),
  }));

  describe(`two servers with ${name}`, () => {
    const test = <A, E>(
      label: string,
      self: () => Effect.Effect<A, E, Scope.Scope>,
    ): void => {
      it.live(label, self, timeout);
    };

    test("replays to a retry that reaches the other server", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const a = yield* start;
        const b = yield* start;

        const first = yield* a(create(5));
        const retry = yield* b(create(5));

        expect(first.status).toBe(200);
        expect(retry.status).toBe(200);
        expect(retry.headers["idempotent-replayed"]).toBe("true");
        expect(retry.headers["content-type"]).toBe(
          first.headers["content-type"],
        );
        expect(yield* retry.arrayBuffer).toEqual(yield* first.arrayBuffer);
        expect(yield* a(charges)).toBe(1);
        expect(yield* b(charges)).toBe(0);
      }));

    test("answers 409 on one server while the request runs on the other, then replays it", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const a = yield* start;
        const b = yield* start;
        yield* a(hold);
        const first = yield* Effect.forkChild(a(create(5)));
        yield* a(chargesReach(1));

        expect((yield* b(create(5))).status).toBe(409);

        yield* a(resume);
        const payment = yield* (yield* Fiber.join(first)).json;
        const retry = yield* b(create(5));
        expect(retry.headers["idempotent-replayed"]).toBe("true");
        expect(yield* retry.json).toEqual(payment);
        expect(yield* b(charges)).toBe(0);
      }));

    test("answers 422 on one server to a key the other saw with a different request", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const a = yield* start;
        const b = yield* start;

        yield* a(create(5));
        expect((yield* b(create(6))).status).toBe(422);
        expect(yield* b(charges)).toBe(0);
      }));

    test("runs the handler once for many concurrent requests spread over both", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const a = yield* start;
        const b = yield* start;

        const responses = yield* Effect.all(
          Array.from({ length: 20 }, (_, index) =>
            (index % 2 === 0 ? a : b)(create(5)),
          ),
          { concurrency: "unbounded" },
        );

        const replayed = responses.filter(
          (response) => response.headers["idempotent-replayed"] === "true",
        );
        const ran = responses.filter(
          (response) => response.status === 200 && !replayed.includes(response),
        );
        const refused = responses.filter((response) => response.status === 409);
        expect(ran).toHaveLength(1);
        expect(replayed.length + refused.length).toBe(19);
        expect((yield* a(charges)) + (yield* b(charges))).toBe(1);
      }));

    test("lets the other server run a request whose first attempt failed", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const a = yield* start;
        const b = yield* start;

        expect((yield* a(create(-1))).status).toBe(402);
        const retry = yield* b(create(-1));
        expect(retry.status).toBe(402);
        expect(retry.headers["idempotent-replayed"]).toBeUndefined();
        expect(yield* b(charges)).toBe(1);
      }));

    test("keeps the same key of two users apart on both servers", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const a = yield* start;
        const b = yield* start;

        yield* a(create(5, { user: "alice" }));
        const other = yield* b(create(5, { user: "bob" }));
        expect(other.headers["idempotent-replayed"]).toBeUndefined();
        expect(yield* b(charges)).toBe(1);
      }));

    test("replays after a restart: to a server started when the first had stopped", () =>
      Effect.gen(function* () {
        const { start } = yield* cluster;
        const first = yield* Effect.scoped(
          Effect.gen(function* () {
            const a = yield* start;
            return yield* (yield* a(create(5))).json;
          }),
        );

        const b = yield* start;
        const retry = yield* b(create(5));
        expect(retry.headers["idempotent-replayed"]).toBe("true");
        expect(yield* retry.json).toEqual(first);
        expect(yield* b(charges)).toBe(0);
      }));
  });
};
