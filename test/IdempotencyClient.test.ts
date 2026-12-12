/**
 * `IdempotencyClient` through the whole `HttpApi` pipeline, with a typed
 * client and no socket, under the test clock. A connection that fails is
 * `test/e2e/client.test.ts`'s job: here every request reaches the server.
 */
import { Effect, Fiber, Layer, Schedule, type Scope } from "effect";
import { HttpServer } from "effect/http";
import { HttpApiTest } from "effect/http-api";
import { TestClock } from "effect/testing";
import {
  IdempotencyClient,
  IdempotencyKey,
  IdempotencyStore,
} from "../src/index.ts";
import * as Payments from "./fixtures/Payments.ts";
import {
  describe,
  expect,
  it,
  type TestServices,
} from "./support/EffectTest.ts";

const environment = Layer.mergeAll(
  Payments.layer.pipe(Layer.provide(IdempotencyStore.layerMemory)),
  HttpServer.layerServices,
);

/** The typed client, with the client half of the idempotency middleware. */
const client = HttpApiTest.groups(Payments.Api, ["payments", "control"]).pipe(
  Effect.provide(IdempotencyClient.layer(Payments.PaymentIdempotency)),
);

/** The same client without it. */
const bareClient = HttpApiTest.groups(Payments.Api, ["payments", "control"]);

/**
 * Creates a payment as `alice` with the key `run` gives it, and records each
 * key it is given, one per attempt.
 */
const pay = (
  amount: number,
  keys: Array<IdempotencyKey.IdempotencyKey>,
  options?: IdempotencyClient.Options,
) =>
  Effect.flatMap(client, (api) =>
    IdempotencyClient.run((key) => {
      keys.push(key);
      return api.payments.create({
        payload: { amount },
        headers: { "x-user": "alice", "idempotency-key": key },
      });
    }, options),
  );

const charges = Effect.flatMap(Payments.Ledger, (ledger) => ledger.charges);

/** Makes charges wait until `resume`, or until the test ends. */
const holdCharges = Effect.flatMap(Payments.Ledger, (ledger) =>
  Effect.acquireRelease(ledger.hold, () => ledger.resume),
);

describe("IdempotencyClient", () => {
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

  test("makes one key for an operation and sends it", () =>
    Effect.gen(function* () {
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      expect(yield* pay(5, keys)).toEqual({ id: "pay_1", amount: 5 });
      expect(keys).toHaveLength(1);
      expect(keys[0]).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
      );
      expect(yield* charges).toBe(1);
    }));

  test("makes a new key for each operation", () =>
    Effect.gen(function* () {
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      expect((yield* pay(5, keys)).id).toBe("pay_1");
      expect((yield* pay(5, keys)).id).toBe("pay_2");
      expect(new Set(keys).size).toBe(2);
    }));

  test("makes a key of its own for each of many operations at once", () =>
    Effect.gen(function* () {
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const payments = yield* Effect.all(
        Array.from({ length: 20 }, () => pay(5, keys)),
        { concurrency: "unbounded" },
      );
      expect(new Set(keys).size).toBe(20);
      expect(new Set(payments.map((payment) => payment.id)).size).toBe(20);
      expect(yield* charges).toBe(20);
    }));

  test("resumes an operation with a key the caller kept", () =>
    Effect.gen(function* () {
      const key = yield* IdempotencyClient.makeKey;
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const first = yield* pay(5, keys, { key });
      expect(yield* pay(5, keys, { key })).toEqual(first);
      expect(keys).toEqual([key, key]);
      expect(yield* charges).toBe(1);
    }));

  test("retries with the same key while the first request runs", () =>
    Effect.gen(function* () {
      const ledger = yield* Payments.Ledger;
      const key = IdempotencyKey.IdempotencyKey.make("order-1042");
      yield* holdCharges;
      const first = yield* Effect.forkChild(pay(5, [], { key }));
      yield* ledger.held;

      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const retry = yield* Effect.forkChild(pay(5, keys, { key }));
      // The retry is answered 409 and waits for its next attempt.
      yield* TestClock.adjust("1 second");
      expect(keys.length).toBeGreaterThan(1);

      yield* ledger.resume;
      const payment = yield* Fiber.join(first);
      yield* TestClock.adjust("10 seconds");
      expect(yield* Fiber.join(retry)).toEqual(payment);
      expect(new Set(keys)).toEqual(new Set([key]));
      expect(yield* charges).toBe(1);
    }));

  test("gives up on a running request when the schedule ends", () =>
    Effect.gen(function* () {
      const ledger = yield* Payments.Ledger;
      const key = IdempotencyKey.IdempotencyKey.make("order-1042");
      yield* holdCharges;
      const first = yield* Effect.forkChild(pay(5, [], { key }));
      yield* ledger.held;

      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const retry = yield* Effect.forkChild(
        Effect.flip(
          pay(5, keys, {
            key,
            schedule: Schedule.spaced("1 second").pipe(
              Schedule.upTo({ times: 2 }),
            ),
          }),
        ),
      );
      yield* TestClock.adjust("10 seconds");
      expect((yield* Fiber.join(retry))._tag).toBe("IdempotencyKeyInProgress");
      expect(keys).toHaveLength(3);

      yield* ledger.resume;
      yield* Fiber.join(first);
    }));

  test("does not retry a key used with a different request", () =>
    Effect.gen(function* () {
      const key = IdempotencyKey.IdempotencyKey.make("order-1042");
      yield* pay(5, [], { key });
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const error = yield* Effect.flip(pay(6, keys, { key }));
      expect(error._tag).toBe("IdempotencyKeyMismatch");
      expect(keys).toHaveLength(1);
    }));

  test("returns an endpoint's own error as it is, once", () =>
    Effect.gen(function* () {
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const error = yield* Effect.flip(pay(-1, keys));
      expect(error).toBeInstanceOf(Payments.Declined);
      expect(keys).toHaveLength(1);
      expect(yield* charges).toBe(1);
    }));

  test("does not retry without the client half of the middleware", () =>
    Effect.gen(function* () {
      const ledger = yield* Payments.Ledger;
      const api = yield* bareClient;
      const key = IdempotencyKey.IdempotencyKey.make("order-1042");
      yield* holdCharges;
      const first = yield* Effect.forkChild(pay(5, [], { key }));
      yield* ledger.held;

      let attempts = 0;
      const error = yield* Effect.flip(
        IdempotencyClient.run(
          (key) => {
            attempts++;
            return api.payments.create({
              payload: { amount: 5 },
              headers: { "x-user": "alice", "idempotency-key": key },
            });
          },
          { key },
        ),
      );
      expect(error._tag).toBe("IdempotencyKeyInProgress");
      expect(attempts).toBe(1);

      yield* ledger.resume;
      yield* Fiber.join(first);
    }));

  test("adds the key to a request that does not send the header", () =>
    Effect.gen(function* () {
      const api = yield* client;
      const key = IdempotencyKey.IdempotencyKey.make("order-1042");
      const create = IdempotencyClient.run(
        () =>
          api.payments.create({
            payload: { amount: 5 },
            headers: { "x-user": "alice" },
          }),
        { key },
      );
      const first = yield* create;
      expect(yield* create).toEqual(first);
      // The same key, sent by hand, gets the same payment.
      expect(yield* pay(5, [], { key })).toEqual(first);
      expect(yield* charges).toBe(1);
    }));

  test("leaves a request outside run as it is", () =>
    Effect.gen(function* () {
      const api = yield* client;
      const error = yield* Effect.flip(
        api.payments.create({
          payload: { amount: 5 },
          headers: { "x-user": "alice" },
        }),
      );
      expect(error._tag).toBe("IdempotencyKeyMissing");
      expect(yield* charges).toBe(0);
    }));
});

describe('IdempotencyClient with unstorableResponse: "retain"', () => {
  // A payment is larger than 16 bytes, so its response is not stored, and
  // the key is kept: a retry is answered 410.
  const retaining = Layer.mergeAll(
    Payments.layerWith({
      unstorableResponse: "retain",
      maxStoredBytes: 16,
    }).pipe(Layer.provide(IdempotencyStore.layerMemory)),
    HttpServer.layerServices,
  );

  it.effect("does not retry a response that is unavailable", () =>
    Effect.gen(function* () {
      const key = IdempotencyKey.IdempotencyKey.make("order-1042");
      yield* pay(5, [], { key });
      const keys: Array<IdempotencyKey.IdempotencyKey> = [];
      const error = yield* Effect.flip(pay(5, keys, { key }));
      expect(error._tag).toBe("IdempotencyKeyResponseUnavailable");
      expect(keys).toHaveLength(1);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(retaining)),
  );
});
