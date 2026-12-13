import { Effect, flow, Layer } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import { HttpApiClient } from "effect/http-api";
import { IdempotencyClient } from "effect-idempotency";
import { Api, PaymentIdempotency } from "./Api.ts";

const pay = Effect.gen(function* () {
  const client = yield* HttpApiClient.make(Api, {
    transformClient: HttpClient.mapRequest(
      flow(
        HttpClientRequest.prependUrl("http://localhost:3000"),
        HttpClientRequest.bearerToken("dev-token"),
      ),
    ),
  });

  // One key per operation, made by `run` and sent again on every retry.
  return yield* IdempotencyClient.run((key) =>
    client.payments.create({
      headers: { "idempotency-key": key },
      payload: { amount: 5 },
    }),
  );
}).pipe(
  Effect.provide(
    Layer.merge(
      FetchHttpClient.layer,
      // The client half of the middleware: it tells `run` which calls the
      // server protects, so only those are retried.
      IdempotencyClient.layer(PaymentIdempotency),
    ),
  ),
);

Effect.runPromise(pay).then(console.log, console.error);
