/**
 * `IdempotencyStore.layerRedis`, on the Redis of `support/redisBackend.ts`.
 *
 * The contract every store passes comes first. The rest is what only a store
 * in Redis can get wrong: what it writes, the TTL it gives a key, sharing it
 * between servers, and a Redis that fails or has forgotten its scripts.
 */
import { Context, Duration, Effect, Layer, Schema, type Scope } from "effect";
import { Redis } from "effect/persistence";
import { TestClock } from "effect/testing";
import { IdempotencyKey, IdempotencyStore } from "../src/index.ts";
import * as redisStore from "../src/internal/redisStore.ts";
import { describe, expect, it } from "./support/EffectTest.ts";
import {
  client,
  isolatedPrefix,
  layerRedisOn,
  redisUrl,
  storeLayer,
} from "./support/redisBackend.ts";
import { reportMissingServer } from "./support/sqlBackends.ts";
import { storeContract } from "./support/storeContract.ts";

type Store = IdempotencyStore.IdempotencyStore["Service"];

const lockExpiry = Duration.minutes(5);
const retention = Duration.hours(1);
const timeout = 30_000;

const response: IdempotencyStore.StoredResponse = {
  status: 201,
  statusText: "Created",
  headers: { "content-type": "application/json" },
  cookies: ["session=abc; Path=/"],
  body: new Uint8Array([123, 125]),
};
/** `response` as the `response` field holds it. */
const responseJson =
  '{"status":201,"statusText":"Created","headers":{"content-type":"application/json"},"cookies":["session=abc; Path=/"],"body":"e30="}';

const claim = (store: Store, key: string, fingerprint = "fingerprint") =>
  store.claim({
    scope: "scope",
    key: IdempotencyKey.IdempotencyKey.make(key),
    fingerprint: IdempotencyStore.Fingerprint.make(fingerprint),
    lockExpiry,
  });

/** Claims a free key and returns the claim. */
const claimed = (store: Store, key: string) =>
  Effect.flatMap(claim(store, key), (result) =>
    result._tag === "Claimed"
      ? Effect.succeed(result.claim)
      : Effect.die(new Error(`Expected to claim "${key}", got ${result._tag}`)),
  );

const tag = (store: Store, key: string) =>
  Effect.map(claim(store, key), (result) => result._tag);

reportMissingServer("Redis", "TEST_REDIS_URL");

if (redisUrl !== undefined) {
  const url = redisUrl;

  storeContract("layerRedis", storeLayer(url), { modelRuns: 50, timeout });

  /**
   * A prefix of the test's own, a Redis client, and a way to open the store
   * on another client, as another server would.
   */
  const setup = Effect.gen(function* () {
    const prefix = yield* isolatedPrefix(url);
    const redis = Context.get(yield* Layer.build(client(url)), Redis.Redis);
    const open = (options?: redisStore.Options) =>
      Effect.map(
        Layer.build(
          options === undefined
            ? layerRedisOn(url, prefix)
            : IdempotencyStore.layerRedis(options).pipe(
                Layer.provide(client(url)),
              ),
        ),
        (context) => Context.get(context, IdempotencyStore.IdempotencyStore),
      );
    const keyOf = (key: string, scope = "scope") =>
      redisStore.redisKey(prefix, scope, key);
    /** The hash of a key, as Redis holds it. Bun's client speaks RESP3. */
    const hash = (key: string) =>
      Effect.flatMap(
        redis.send("HGETALL", keyOf(key)),
        Schema.decodeUnknownEffect(Schema.Record(Schema.String, Schema.String)),
      );
    const ttl = (key: string) => redis.send<number>("PTTL", keyOf(key));
    return { hash, keyOf, open, prefix, redis, ttl };
  });

  const test = <A, E>(
    label: string,
    self: () => Effect.Effect<A, E, Scope.Scope>,
  ): void => {
    it.effect(label, self, timeout);
  };

  describe("layerRedis: its keys", () => {
    // What a key looks like outlives the version of the package that wrote
    // it. These two tests are that promise: change them only with a
    // migration.
    test("writes a claim and its response as documented", () =>
      Effect.gen(function* () {
        const { hash, keyOf, open, prefix, ttl } = yield* setup;
        const store = yield* open();
        yield* TestClock.adjust("10 seconds");

        expect(keyOf("k")).toBe(`${prefix}:["scope","k"]`);
        const first = yield* claimed(store, "k");
        expect(yield* hash("k")).toEqual({
          fingerprint: "fingerprint",
          token: first.token,
          expires_at: String(10_000 + Duration.toMillis(lockExpiry)),
        });
        // Redis removes a claim a day after its lock expired.
        const claimTtl = Duration.toMillis(
          Duration.sum(lockExpiry, redisStore.abandonedAfter),
        );
        expect(yield* ttl("k")).toBeLessThanOrEqual(claimTtl);
        expect(yield* ttl("k")).toBeGreaterThan(claimTtl - 10_000);

        yield* TestClock.adjust("1 second");
        yield* store.complete(first, response, retention);
        expect(yield* hash("k")).toEqual({
          fingerprint: "fingerprint",
          token: first.token,
          expires_at: String(11_000 + Duration.toMillis(retention)),
          response: responseJson,
        });
        // And a response when its retention is over.
        expect(yield* ttl("k")).toBeLessThanOrEqual(
          Duration.toMillis(retention),
        );
        expect(yield* ttl("k")).toBeGreaterThan(
          Duration.toMillis(retention) - 10_000,
        );
      }));

    test("reads a key written as documented", () =>
      Effect.gen(function* () {
        const { keyOf, open, redis } = yield* setup;
        const store = yield* open();
        yield* redis.send(
          "HSET",
          keyOf("k"),
          "fingerprint",
          "fingerprint",
          "token",
          "written-by-hand",
          "expires_at",
          "1",
          "response",
          responseJson,
        );

        expect(yield* claim(store, "k", "other")).toEqual({
          _tag: "Completed",
          fingerprint: IdempotencyStore.Fingerprint.make("fingerprint"),
          response,
        });
        yield* TestClock.adjust(1);
        expect(yield* tag(store, "k")).toBe("Claimed");
      }));

    test("keeps to its prefix, so two prefixes on one Redis hold two sets of keys", () =>
      Effect.gen(function* () {
        const { open, prefix, redis } = yield* setup;
        const store = yield* open();
        const other = yield* open({ prefix: `${prefix}:other` });
        yield* claimed(store, "k");

        expect(yield* tag(other, "k")).toBe("Claimed");
        expect(yield* tag(store, "k")).toBe("InProgress");
        // `SCAN` need not return every match in one call.
        const keys: Array<string> = [];
        let cursor = "0";
        do {
          const [next, found] = yield* redis.send<[string, Array<string>]>(
            "SCAN",
            cursor,
            "MATCH",
            `${prefix}:*`,
          );
          keys.push(...found);
          cursor = next;
        } while (cursor !== "0");
        expect([...keys].sort()).toEqual([
          `${prefix}:["scope","k"]`,
          `${prefix}:other:["scope","k"]`,
        ]);
      }));

    test("keeps a response with an infinite retention", () =>
      Effect.gen(function* () {
        const { open, ttl } = yield* setup;
        const store = yield* open();
        yield* store.complete(
          yield* claimed(store, "k"),
          response,
          Duration.infinity,
        );

        expect(yield* ttl("k")).toBeGreaterThan(
          Duration.toMillis(Duration.days(365 * 1000)),
        );
        yield* TestClock.adjust(Duration.days(30));
        expect(yield* tag(store, "k")).toBe("Completed");
      }));

    // The TTL is Redis's own and runs in real time.
    it.live(
      "lets Redis remove a response when its retention is over",
      () =>
        Effect.gen(function* () {
          const { keyOf, open, redis } = yield* setup;
          const store = yield* open();
          yield* store.complete(
            yield* claimed(store, "k"),
            response,
            Duration.millis(50),
          );
          expect(yield* redis.send<number>("EXISTS", keyOf("k"))).toBe(1);

          yield* Effect.sleep("100 millis");
          expect(yield* redis.send<number>("EXISTS", keyOf("k"))).toBe(0);
          expect(yield* tag(store, "k")).toBe("Claimed");
        }),
      timeout,
    );

    test("removes a key at once when a response is kept for no time", () =>
      Effect.gen(function* () {
        const { keyOf, open, redis } = yield* setup;
        const store = yield* open();
        yield* store.complete(
          yield* claimed(store, "k"),
          response,
          Duration.zero,
        );

        expect(yield* redis.send<number>("EXISTS", keyOf("k"))).toBe(0);
        expect(yield* tag(store, "k")).toBe("Claimed");
      }));
  });

  describe("layerRedis: servers that share a Redis", () => {
    test("shows each server what the other did with a key", () =>
      Effect.gen(function* () {
        const { open } = yield* setup;
        const a = yield* open();
        const b = yield* open();

        const first = yield* claimed(a, "k");
        expect(yield* claim(b, "k", "other")).toEqual({
          _tag: "InProgress",
          fingerprint: IdempotencyStore.Fingerprint.make("fingerprint"),
        });
        yield* a.complete(first, response, retention);
        expect(yield* claim(b, "k")).toMatchObject({
          _tag: "Completed",
          response,
        });

        yield* a.release(yield* claimed(a, "released"));
        expect(yield* tag(b, "released")).toBe("Claimed");
      }));

    test("gives one of two servers a key they race for", () =>
      Effect.gen(function* () {
        const { open } = yield* setup;
        const a = yield* open();
        const b = yield* open();

        for (const key of ["free", "expired"]) {
          if (key === "expired") {
            yield* claimed(a, key);
            yield* TestClock.adjust(lockExpiry);
          }
          const results = yield* Effect.all(
            Array.from({ length: 100 }, (_, index) =>
              tag(index % 2 === 0 ? a : b, key),
            ),
            { concurrency: "unbounded" },
          );
          expect(results.filter((result) => result === "Claimed")).toHaveLength(
            1,
          );
          expect(
            results.filter((result) => result === "InProgress"),
          ).toHaveLength(99);
        }
      }));

    test("does not let a server finish a claim of the same key by another", () =>
      Effect.gen(function* () {
        const { open } = yield* setup;
        const a = yield* open();
        const b = yield* open();

        const first = yield* claimed(a, "k");
        yield* TestClock.adjust(lockExpiry);
        const second = yield* claimed(b, "k");
        expect(second.token).not.toBe(first.token);

        yield* a.complete(first, response, retention);
        expect(yield* tag(a, "k")).toBe("InProgress");
        yield* a.release(first);
        expect(yield* tag(b, "k")).toBe("InProgress");

        yield* b.complete(second, { ...response, status: 202 }, retention);
        expect(yield* claim(a, "k")).toMatchObject({
          _tag: "Completed",
          response: { status: 202 },
        });
      }));
  });

  describe("layerRedis: when something is wrong", () => {
    // A failover, a restart or `SCRIPT FLUSH` empties Redis's script cache.
    test("loads its scripts again when Redis has forgotten them", () =>
      Effect.gen(function* () {
        const { open, redis } = yield* setup;
        const store = yield* open();
        const first = yield* claimed(store, "k");
        yield* redis.send("SCRIPT", "FLUSH");

        yield* store.complete(first, response, retention);
        expect(yield* tag(store, "k")).toBe("Completed");
        yield* redis.send("SCRIPT", "FLUSH");
        yield* store.release(yield* claimed(store, "released"));
        expect(yield* tag(store, "released")).toBe("Claimed");
      }));

    test("fails with IdempotencyStoreError when Redis refuses", () =>
      Effect.gen(function* () {
        const { keyOf, open, redis } = yield* setup;
        const store = yield* open();
        const first = yield* claimed(store, "k");
        // A key of another type, which the scripts cannot read as a hash.
        yield* redis.send("SET", keyOf("k"), "not a hash");

        for (const operation of [
          claim(store, "k"),
          store.complete(first, response, retention),
          store.release(first),
        ]) {
          const error = yield* Effect.flip(operation);
          expect(error).toBeInstanceOf(IdempotencyStore.IdempotencyStoreError);
          expect(error.cause).toBeInstanceOf(Redis.RedisError);
        }
      }));

    test("fails, and does not hand out the key, when a stored response cannot be read", () =>
      Effect.gen(function* () {
        const { keyOf, open, redis } = yield* setup;
        const store = yield* open();
        const expiresAt = String(Duration.toMillis(retention));
        for (const [key, stored] of [
          ["cut-off", '{"status":20'],
          ["not-a-response", '{"status":"200"}'],
        ] as const) {
          yield* redis.send(
            "HSET",
            keyOf(key),
            "fingerprint",
            "fingerprint",
            "token",
            "written-by-hand",
            "expires_at",
            expiresAt,
            "response",
            stored,
          );
          expect(yield* Effect.flip(claim(store, key))).toBeInstanceOf(
            IdempotencyStore.IdempotencyStoreError,
          );
        }

        // It is in the way for no longer than its retention.
        yield* TestClock.adjust(retention);
        expect(yield* tag(store, "cut-off")).toBe("Claimed");
      }));

    test("takes any scope, a NUL character and characters past ASCII included", () =>
      Effect.gen(function* () {
        const { open } = yield* setup;
        const store = yield* open();
        const claimIn = (scope: string) =>
          Effect.map(
            store.claim({
              scope,
              key: IdempotencyKey.IdempotencyKey.make("k"),
              fingerprint: IdempotencyStore.Fingerprint.make("fingerprint"),
              lockExpiry,
            }),
            (result) => result._tag,
          );

        for (const scope of ["a\0b", "a", "a\0", "🔑", '"],["', "\ud800"]) {
          expect(yield* claimIn(scope)).toBe("Claimed");
        }
        // A lone surrogate is not U+FFFD, which UTF-8 would turn it into.
        expect(yield* claimIn("�")).toBe("Claimed");
        expect(yield* claimIn("a\0b")).toBe("InProgress");
      }));
  });
}
