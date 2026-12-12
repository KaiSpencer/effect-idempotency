/**
 * `IdempotencyClient` over a real connection whose answers can be lost: the
 * server runs the request, and the client sees a `TransportError` instead of
 * the response, as when a connection drops or a timeout fires after the
 * server has done its work.
 */
import { Effect, Stream } from "effect";
import { HttpClient, HttpClientError } from "effect/http";
import { HttpApiClient } from "effect/http-api";
import {
  IdempotencyClient,
  IdempotencyKey,
  IdempotencyStore,
} from "../../src/index.ts";
import * as Payments from "../fixtures/Payments.ts";
import { describe, expect, it } from "../support/EffectTest.ts";
import { serve } from "./bunServer.ts";
import { charges } from "./scenarios.ts";

const server = serve(IdempotencyStore.layerMemory);

/**
 * Sends each request, and loses the answer to the first `lost` of them, or to
 * those `lost` picks by their number from 1: the server has run the request,
 * and the client sees a `TransportError`. `sent` counts every request that
 * went out, and `paths` lists them.
 */
const losingAnswers = (lost: number | ((sent: number) => boolean)) => {
  const loses =
    typeof lost === "number" ? (sent: number) => sent <= lost : lost;
  const counter = { sent: 0, paths: [] as Array<string> };
  const transform = (client: HttpClient.HttpClient): HttpClient.HttpClient =>
    HttpClient.transform(client, (effect, request) =>
      Effect.flatMap(effect, (response) => {
        counter.paths.push(new URL(request.url).pathname);
        return !loses(++counter.sent)
          ? Effect.succeed(response)
          : Effect.fail(
              new HttpClientError.HttpClientError({
                reason: new HttpClientError.TransportError({
                  request,
                  description: "The connection closed before the answer",
                }),
              }),
            );
      }),
    );
  return { counter, transform };
};

/** A typed client that loses answers as {@link losingAnswers} does. */
const losingClient = (lost: Parameters<typeof losingAnswers>[0]) =>
  Effect.gen(function* () {
    const { counter, transform } = losingAnswers(lost);
    const api = yield* HttpApiClient.make(Payments.Api, {
      transformClient: transform,
    });
    return { api, counter };
  }).pipe(Effect.provide(IdempotencyClient.layer(Payments.PaymentIdempotency)));

describe("IdempotencyClient over a connection that loses answers", () => {
  it.live("charges once when the first answer is lost", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(1);
      const payment = yield* IdempotencyClient.run((key) =>
        api.payments.create({
          payload: { amount: 5 },
          headers: { "x-user": "alice", "idempotency-key": key },
        }),
      );
      expect(payment).toEqual({ id: "pay_1", amount: 5 });
      expect(counter.sent).toBe(2);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("charges once when several answers are lost", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(3);
      const payment = yield* IdempotencyClient.run((key) =>
        api.payments.create({
          payload: { amount: 5 },
          headers: { "x-user": "alice", "idempotency-key": key },
        }),
      );
      expect(payment).toEqual({ id: "pay_1", amount: 5 });
      expect(counter.sent).toBe(4);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  // What `run` is for: a key made inside the retry is a new key on every
  // attempt, so the server runs each one.
  it.live("charges twice with a key made inside Effect.retry", () =>
    Effect.gen(function* () {
      const { api } = yield* losingClient(1);
      yield* Effect.suspend(() =>
        api.payments.create({
          payload: { amount: 5 },
          headers: {
            "x-user": "alice",
            "idempotency-key": IdempotencyKey.IdempotencyKey.make(
              crypto.randomUUID(),
            ),
          },
        }),
      ).pipe(Effect.retry({ times: 1 }));
      expect(yield* charges).toBe(2);
    }).pipe(Effect.provide(server)),
  );

  it.live("does not retry a call that makes its own key", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(1);
      const error = yield* Effect.flip(
        IdempotencyClient.run(() =>
          api.payments.create({
            payload: { amount: 5 },
            headers: {
              "x-user": "alice",
              "idempotency-key": IdempotencyKey.IdempotencyKey.make(
                crypto.randomUUID(),
              ),
            },
          }),
        ),
      );
      expect(error._tag).toBe("HttpClientError");
      expect(counter.sent).toBe(1);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("charges once for bytes when the first answer is lost", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(1);
      // Encoded once, outside the call, so every attempt sends these bytes.
      const body = new TextEncoder().encode("receipt");
      const payment = yield* IdempotencyClient.run((key) =>
        api.payments.bytes({
          payload: body,
          headers: { "x-user": "alice", "idempotency-key": key },
        }),
      );
      expect(payment).toEqual({ id: "pay_1", amount: body.length });
      expect(counter.sent).toBe(2);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("does not retry an unprotected call made after a protected one", () =>
    Effect.gen(function* () {
      // The payment is answered; the answer to the count after it is lost.
      const { api, counter } = yield* losingClient((sent) => sent === 2);
      const error = yield* Effect.flip(
        IdempotencyClient.run((key) =>
          api.payments
            .create({
              payload: { amount: 5 },
              headers: { "x-user": "alice", "idempotency-key": key },
            })
            .pipe(Effect.andThen(api.control.charges())),
        ),
      );
      expect(error._tag).toBe("HttpClientError");
      expect(counter.paths).toEqual(["/payments", "/control/charges"]);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("does not retry a streamed body", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(1);
      const error = yield* Effect.flip(
        IdempotencyClient.run((key) =>
          api.payments.upload({
            payload: Stream.make(new Uint8Array([1, 2, 3])),
            headers: { "x-user": "alice", "idempotency-key": key },
          }),
        ),
      );
      expect(error._tag).toBe("HttpClientError");
      expect(counter.sent).toBe(1);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("does not retry form data", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(1);
      const error = yield* Effect.flip(
        IdempotencyClient.run((key) => {
          const form = new FormData();
          form.append("amount", "5");
          return api.payments.invoiceParts({
            payload: form,
            headers: { "x-user": "alice", "idempotency-key": key },
          });
        }),
      );
      expect(error._tag).toBe("HttpClientError");
      expect(counter.sent).toBe(1);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("does not retry an endpoint without the middleware", () =>
    Effect.gen(function* () {
      const { api, counter } = yield* losingClient(1);
      const error = yield* Effect.flip(
        IdempotencyClient.run(() => api.control.charges()),
      );
      expect(error._tag).toBe("HttpClientError");
      expect(counter.sent).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("does not retry without the client half of the middleware", () =>
    Effect.gen(function* () {
      const { counter, transform } = losingAnswers(1);
      const api = yield* HttpApiClient.make(Payments.Api, {
        transformClient: transform,
      });
      const error = yield* Effect.flip(
        IdempotencyClient.run((key) =>
          api.payments.create({
            payload: { amount: 5 },
            headers: { "x-user": "alice", "idempotency-key": key },
          }),
        ),
      );
      expect(error._tag).toBe("HttpClientError");
      expect(counter.sent).toBe(1);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );

  it.live("retries a timeout that fires after the server has answered", () =>
    Effect.gen(function* () {
      let sent = 0;
      const api = yield* HttpApiClient.make(Payments.Api, {
        // The first answer is held back past the timeout.
        transformClient: (client) =>
          client.pipe(
            HttpClient.transform((effect) =>
              Effect.tap(effect, () =>
                ++sent === 1 ? Effect.sleep("200 millis") : Effect.void,
              ),
            ),
            HttpClient.timeout("50 millis"),
          ),
      }).pipe(
        Effect.provide(IdempotencyClient.layer(Payments.PaymentIdempotency)),
      );
      const payment = yield* IdempotencyClient.run((key) =>
        api.payments.create({
          payload: { amount: 5 },
          headers: { "x-user": "alice", "idempotency-key": key },
        }),
      );
      expect(payment).toEqual({ id: "pay_1", amount: 5 });
      expect(sent).toBe(2);
      expect(yield* charges).toBe(1);
    }).pipe(Effect.provide(server)),
  );
});
