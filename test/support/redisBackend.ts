/**
 * The Redis the Redis store is tested on: a server, when `TEST_REDIS_URL`
 * names one, through Bun's own client. CI sets the variable; see
 * CONTRIBUTING.md to run one locally.
 *
 * Every test works under a key prefix of its own, whose keys it deletes, so
 * the server can be any one you do not mind keys named `test:...` appearing
 * in, and tests never see each other's keys.
 */
import { BunRedis } from "@effect/platform-bun";
import { Effect, Layer, type Scope } from "effect";
import { Redis } from "effect/persistence";
import { IdempotencyStore } from "../../src/index.ts";

export const redisUrl = process.env.TEST_REDIS_URL;

/** A client of the Redis at `url`, as another server would have. */
export const client = (url: string): Layer.Layer<Redis.Redis> =>
  BunRedis.layer({ url });

let prefixes = 0;

/** Deletes every key under `prefix`, a batch at a time. */
const deleteKeys = (url: string, prefix: string) =>
  Effect.gen(function* () {
    const redis = yield* Redis.Redis;
    let cursor = "0";
    do {
      const [next, keys] = yield* redis.send<[string, Array<string>]>(
        "SCAN",
        cursor,
        "MATCH",
        `${prefix}:*`,
        "COUNT",
        "1000",
      );
      if (keys.length > 0) yield* redis.send("DEL", ...keys);
      cursor = next;
    } while (cursor !== "0");
  }).pipe(Effect.provide(client(url)), Effect.orDie);

/**
 * A prefix no other test uses, whose keys are deleted when the scope
 * closes.
 */
export const isolatedPrefix = (
  url: string,
): Effect.Effect<string, never, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.sync(() => `test:${process.pid}:${++prefixes}`),
    (prefix) => deleteKeys(url, prefix),
  );

/** `IdempotencyStore.layerRedis` as an application provides it. */
export const layerRedisOn = (
  url: string,
  prefix: string,
): Layer.Layer<IdempotencyStore.IdempotencyStore> =>
  IdempotencyStore.layerRedis({ prefix }).pipe(Layer.provide(client(url)));

/**
 * A store under a prefix of its own. Each build of the layer is another
 * client of it.
 */
export const sharedStore = (
  url: string,
): Effect.Effect<
  Layer.Layer<IdempotencyStore.IdempotencyStore>,
  never,
  Scope.Scope
> => Effect.map(isolatedPrefix(url), (prefix) => layerRedisOn(url, prefix));

/** A store under a prefix of its own, for the store contract. */
export const storeLayer = (
  url: string,
): Layer.Layer<IdempotencyStore.IdempotencyStore> =>
  Layer.unwrap(sharedStore(url));
