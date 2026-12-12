import { Effect } from "effect";
import { Digest } from "effect/crypto";
import { HttpServerRequest } from "effect/http";
import * as Fingerprint from "../../src/internal/fingerprint.ts";
import { describe, expect, it } from "../support/EffectTest.ts";

const request = (options?: {
  method?: string;
  url?: string;
  body?: string;
  headers?: Record<string, string>;
}) =>
  HttpServerRequest.fromWeb(
    new Request(options?.url ?? "http://localhost/payments?currency=eur", {
      method: options?.method ?? "POST",
      body: options?.body ?? '{"amount":5}',
      headers: options?.headers ?? {},
    }),
  );

/** The fingerprint of a request, with its body. */
const fingerprint = (options?: Parameters<typeof request>[0]) => {
  const incoming = request(options);
  return Effect.flatMap(Effect.orDie(incoming.arrayBuffer), (body) =>
    Effect.provide(Fingerprint.make(incoming, body), Digest.layerWebCrypto),
  );
};

/** The fingerprint of a request, without its body. */
const withoutBody = (options?: Parameters<typeof request>[0]) =>
  Effect.provide(
    Fingerprint.make(request(options), undefined),
    Digest.layerWebCrypto,
  );

describe("Fingerprint", () => {
  it.effect("is the same for the same request", () =>
    Effect.gen(function* () {
      expect(yield* fingerprint()).toBe(yield* fingerprint());
    }),
  );

  it.effect.each([
    ["method", { method: "PUT" }],
    ["path", { url: "http://localhost/refunds?currency=eur" }],
    ["query", { url: "http://localhost/payments?currency=usd" }],
    ["body", { body: '{"amount":6}' }],
    ["body's whitespace", { body: '{ "amount": 5 }' }],
  ] as const)("changes with the %s", ([, change]) =>
    Effect.gen(function* () {
      expect(yield* fingerprint(change)).not.toBe(yield* fingerprint());
    }),
  );

  it.effect.each([
    ["scheme", "https://localhost/payments?currency=eur"],
    ["host", "http://api.example/payments?currency=eur"],
    ["port", "http://localhost:8080/payments?currency=eur"],
  ] as const)("does not change with the scheme, host or port", ([, url]) =>
    Effect.gen(function* () {
      expect(yield* fingerprint({ url })).toBe(yield* fingerprint());
    }),
  );

  it.effect(
    "keeps the path the client asked for when a router rewrites the url",
    () =>
      Effect.gen(function* () {
        const mounted = request().modify({ url: "/?currency=eur" });
        const body = yield* Effect.orDie(mounted.arrayBuffer);
        expect(
          yield* Effect.provide(
            Fingerprint.make(mounted, body),
            Digest.layerWebCrypto,
          ),
        ).toBe(yield* fingerprint());
      }),
  );
});

describe("Fingerprint without the body", () => {
  it.effect("does not change with the body", () =>
    Effect.gen(function* () {
      expect(yield* withoutBody({ body: '{"amount":6}' })).toBe(
        yield* withoutBody(),
      );
    }),
  );

  it.effect("leaves the body unread", () =>
    Effect.gen(function* () {
      const incoming = request();
      yield* Effect.provide(
        Fingerprint.make(incoming, undefined),
        Digest.layerWebCrypto,
      );
      expect(yield* Effect.orDie(incoming.text)).toBe('{"amount":5}');
    }),
  );

  it.effect.each([
    ["method", { method: "PUT" }],
    ["path", { url: "http://localhost/refunds?currency=eur" }],
    ["query", { url: "http://localhost/payments?currency=usd" }],
    ["Content-Digest", { headers: { "content-digest": "sha-256=:a:" } }],
    ["Repr-Digest", { headers: { "repr-digest": "sha-256=:a:" } }],
  ] as const)("changes with the %s", ([, change]) =>
    Effect.gen(function* () {
      expect(yield* withoutBody(change)).not.toBe(yield* withoutBody());
    }),
  );

  it.effect(
    "does not change with the content type, so a new multipart boundary is the same request",
    () =>
      Effect.gen(function* () {
        expect(
          yield* withoutBody({
            headers: { "content-type": "multipart/form-data; boundary=a" },
          }),
        ).toBe(
          yield* withoutBody({
            headers: { "content-type": "multipart/form-data; boundary=b" },
          }),
        );
      }),
  );

  it.effect("tells one digest header from the other", () =>
    Effect.gen(function* () {
      expect(
        yield* withoutBody({ headers: { "content-digest": "sha-256=:a:" } }),
      ).not.toBe(
        yield* withoutBody({ headers: { "repr-digest": "sha-256=:a:" } }),
      );
    }),
  );

  it.effect("never equals the fingerprint of a body", () =>
    Effect.gen(function* () {
      expect(yield* withoutBody()).not.toBe(yield* fingerprint());
    }),
  );
});

describe("Fingerprint with extra headers", () => {
  /** The fingerprint with the body and `names`, of a request with `headers`. */
  const withHeaders = (
    names: ReadonlyArray<string>,
    headers: Record<string, string> = {},
    body = true,
    salt: ReadonlyArray<string> = ["alice", "k1"],
  ) => {
    const incoming = request({ headers });
    return Effect.flatMap(
      body ? Effect.orDie(incoming.arrayBuffer) : Effect.succeed(undefined),
      (bytes) =>
        Effect.provide(
          Fingerprint.make(incoming, bytes, { headers: names, salt }),
          Digest.layerWebCrypto,
        ),
    );
  };

  it.effect("is the plain fingerprint without any, as before the option", () =>
    Effect.gen(function* () {
      expect(yield* withHeaders([])).toBe(yield* fingerprint());
      expect(yield* withHeaders([], {}, false)).toBe(yield* withoutBody());
    }),
  );

  it.effect.each([true, false])(
    "changes with a listed header's value, with the body or not (%p)",
    (body) =>
      Effect.gen(function* () {
        expect(
          yield* withHeaders(["x-tenant"], { "x-tenant": "acme" }, body),
        ).not.toBe(
          yield* withHeaders(["x-tenant"], { "x-tenant": "globex" }, body),
        );
      }),
  );

  it.effect("tells a missing header from an empty one", () =>
    Effect.gen(function* () {
      expect(yield* withHeaders(["x-tenant"])).not.toBe(
        yield* withHeaders(["x-tenant"], { "x-tenant": "" }),
      );
    }),
  );

  it.effect("tells values that run into each other apart", () =>
    Effect.gen(function* () {
      expect(
        yield* withHeaders(["x-a", "x-b"], { "x-a": "1", "x-b": "23" }),
      ).not.toBe(
        yield* withHeaders(["x-a", "x-b"], { "x-a": "12", "x-b": "3" }),
      );
    }),
  );

  it.effect("does not change with a header that is not listed", () =>
    Effect.gen(function* () {
      expect(
        yield* withHeaders(["x-tenant"], { "x-tenant": "a", "x-trace": "1" }),
      ).toBe(
        yield* withHeaders(["x-tenant"], { "x-tenant": "a", "x-trace": "2" }),
      );
    }),
  );

  it.effect("does not hold the values as they were sent", () =>
    Effect.gen(function* () {
      const value = "tenant-7f3a9c";
      const made = yield* withHeaders(["x-tenant"], { "x-tenant": value });
      expect(made).not.toContain(value);
      expect(made).not.toContain("x-tenant");
      expect(made).toMatch(/ extra-headers [0-9a-f]{64}$/);
    }),
  );

  it.effect("hashes a value outside ASCII without losing it", () =>
    Effect.gen(function* () {
      // `Headers` refuses characters past U+00FF, so these are Latin-1.
      expect(yield* withHeaders(["x-name"], { "x-name": "café" })).not.toBe(
        yield* withHeaders(["x-name"], { "x-name": "cafe" }),
      );
    }),
  );

  it.effect(
    "hashes a value with the scope and key, so equal values differ across keys",
    () =>
      Effect.gen(function* () {
        const headers = { "x-tenant": "acme" };
        expect(
          yield* withHeaders(["x-tenant"], headers, true, ["alice", "k1"]),
        ).not.toBe(
          yield* withHeaders(["x-tenant"], headers, true, ["alice", "k2"]),
        );
        expect(
          yield* withHeaders(["x-tenant"], headers, true, ["alice", "k1"]),
        ).not.toBe(
          yield* withHeaders(["x-tenant"], headers, true, ["bob", "k1"]),
        );
      }),
  );

  it.effect("ignores the salt without extra headers", () =>
    Effect.gen(function* () {
      expect(yield* withHeaders([], {}, true, ["bob", "k9"])).toBe(
        yield* fingerprint(),
      );
    }),
  );
});
