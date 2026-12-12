/**
 * What a client sees over a real connection when the middleware keeps the key
 * of a response it does not store: `unstorableResponse: "retain"`. A test
 * file passes `unstorableScenarios` a function that serves the fixture API
 * with the options it is given, as `serve` in `bunServer.ts` does.
 */
import { Effect, Fiber, type Layer, type Scope } from "effect";
import { HttpClient, HttpClientRequest } from "effect/http";
import type * as Payments from "../fixtures/Payments.ts";
import { describe, expect, it } from "../support/EffectTest.ts";
import { charges, chargesReach, create, hold, resume } from "./scenarios.ts";

/**
 * Every response of the fixture is over this limit: the first chunk of a
 * receipt, `receipt for `, is 12 bytes.
 */
const maxStoredBytes = 10;

const receipt = (amount: number) =>
  HttpClientRequest.post("/payments/receipt").pipe(
    HttpClientRequest.setHeaders({
      "x-user": "alice",
      "idempotency-key": "k1",
    }),
    HttpClientRequest.bodyText(JSON.stringify({ amount }), "application/json"),
    HttpClient.execute,
  );

/** Sends `request` until the first request with its key has ended. */
const untilSettled = Effect.fnUntraced(function* <E, R>(
  request: Effect.Effect<{ readonly status: number }, E, R>,
) {
  let response = yield* request;
  while (response.status === 409) {
    yield* Effect.sleep("1 millis");
    response = yield* request;
  }
  return response;
});

export const unstorableScenarios = (
  name: string,
  serve: (
    options: Parameters<typeof Payments.layerWith>[0],
  ) => Layer.Layer<HttpClient.HttpClient>,
  timeout?: number,
): void => {
  const server = serve({ unstorableResponse: "retain", maxStoredBytes });
  const test = <A, E>(
    label: string,
    self: () => Effect.Effect<A, E, HttpClient.HttpClient | Scope.Scope>,
  ): void => {
    it.live(label, () => Effect.provide(Effect.suspend(self), server), timeout);
  };

  describe(`${name}: a response that is not stored, under "retain"`, () => {
    test("is sent, and a retry is answered 410 without running the handler", () =>
      Effect.gen(function* () {
        const first = yield* create(5);
        expect(first.status).toBe(200);
        expect(yield* first.json).toEqual({ id: "pay_1", amount: 5 });

        const retry = yield* create(5);
        expect(retry.status).toBe(410);
        expect(retry.headers["content-type"]).toBe("application/problem+json");
        expect(yield* retry.json).toEqual({
          type: "https://github.com/KaiSpencer/effect-idempotency#idempotency-key-response-unavailable",
          status: 410,
          title:
            "The request with this Idempotency-Key succeeded, but its response was not stored.",
        });
        expect(yield* charges).toBe(1);
      }));

    test("is told apart from a different request with its key, answered 422", () =>
      Effect.gen(function* () {
        yield* create(5);
        expect((yield* create(6)).status).toBe(422);
        expect((yield* create(5)).status).toBe(410);
        expect(yield* charges).toBe(1);
      }));

    test("is read to the end when it is a stream whose client leaves, then answered 410", () =>
      Effect.gen(function* () {
        yield* hold;
        const first = yield* Effect.forkChild(
          Effect.flatMap(receipt(5), (response) => response.text),
        );
        // The first chunk, already over the limit, is sent, and the charge
        // has started.
        yield* chargesReach(1);
        // Interrupting the read aborts it, which closes the connection. The
        // receipt is short enough to fit the middleware's queue, so this does
        // not show that the server saw the client go; that a stream nobody
        // reads is read on past the limit is shown in
        // `test/internal/streamedResponse.test.ts`.
        yield* Fiber.interrupt(first);
        yield* Effect.sleep("20 millis");
        expect((yield* receipt(5)).status).toBe(409);

        yield* resume;
        const retry = yield* untilSettled(receipt(5));
        expect(retry.status).toBe(410);
        expect(yield* charges).toBe(1);
      }));

    test("that fails part way is not kept, so a retry runs the handler again", () =>
      Effect.gen(function* () {
        expect(
          (yield* Effect.exit(
            Effect.flatMap(receipt(-1), (response) => response.text),
          ))._tag,
        ).toBe("Failure");
        let retry = yield* Effect.exit(receipt(-1));
        while (retry._tag === "Success" && retry.value.status === 409) {
          yield* Effect.sleep("1 millis");
          retry = yield* Effect.exit(receipt(-1));
        }
        expect(retry._tag === "Success" && retry.value.status).not.toBe(410);
        // The retry's charge runs in its stream, after its headers arrive.
        yield* chargesReach(2);
        expect(yield* charges).toBe(2);
      }));
  });
};
