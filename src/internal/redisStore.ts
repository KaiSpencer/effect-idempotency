import { Clock, Duration, Effect, Schema } from "effect";
import { SecureRandom } from "effect/crypto";
import { Redis } from "effect/persistence";
import {
  type ClaimResult,
  Fingerprint,
  type IdempotencyStore,
  IdempotencyStoreError,
  StoredResponse,
} from "../IdempotencyStore.ts";

/** The options of `IdempotencyStore.layerRedis`. */
export interface Options {
  /**
   * What the name of every key the store writes starts with, before a `:`.
   * Defaults to `effect-idempotency`. Give two applications on one Redis
   * different prefixes to keep their keys apart.
   */
  readonly prefix?: string | undefined;
}

/** The prefix used when none is given. */
export const defaultPrefix = "effect-idempotency";

/**
 * How long a claim that never finished is kept after its lock expired, as
 * the SQL store keeps it: its request may still complete it.
 */
export const abandonedAfter = Duration.hours(24);

/**
 * The Redis key of a key in a scope. JSON keeps the pair apart whatever
 * characters they hold. Redis compares keys byte for byte, so case and
 * trailing spaces count.
 */
export const redisKey = (prefix: string, scope: string, key: string): string =>
  `${prefix}:${JSON.stringify([scope, key])}`;

/**
 * A time or a duration as a script receives it: whole milliseconds. An
 * infinite one is the largest a `number` counts to exactly, as in the SQL
 * store, which also stays within what `PEXPIRE` accepts.
 */
const millis = (value: number): string =>
  String(Math.min(Math.ceil(value), Number.MAX_SAFE_INTEGER));

/*
 * Each script reads and writes one key, a hash, and runs atomically: Redis
 * runs nothing else while a script runs. Times come from the caller's
 * `Clock`, as the arguments `now` and `expires_at`, so that the answer is
 * the same as from the other stores whatever Redis's own clock says. The
 * key's TTL, which is Redis's, only removes what nobody will read again.
 *
 * The hash holds `fingerprint`, `token`, `expires_at` and, once completed,
 * `response`: the memory store's entry.
 *
 * A script answers with strings alone: Lua's `nil` and `false` read
 * differently over RESP2 and RESP3.
 *
 * The scripts are made when the store is, so that a program that never
 * builds the store need not load `Redis` at all.
 */

/** ARGV: fingerprint, token, now, expires_at, ttl. */
const claimScript = () =>
  Redis.script(
    (
      key: string,
      fingerprint: string,
      token: string,
      now: string,
      expiresAt: string,
      ttl: string,
    ) => [key, fingerprint, token, now, expiresAt, ttl],
    {
      numberOfKeys: 1,
      lua: `
local entry = redis.call("HMGET", KEYS[1], "fingerprint", "expires_at", "response")
if entry[2] and tonumber(entry[2]) > tonumber(ARGV[3]) then
  return { "held", entry[1], entry[3] or "" }
end
redis.call("DEL", KEYS[1])
redis.call("HSET", KEYS[1], "fingerprint", ARGV[1], "token", ARGV[2], "expires_at", ARGV[4])
redis.call("PEXPIRE", KEYS[1], ARGV[5])
return { "claimed" }
`,
    },
  ).withReturnType<unknown>();

/**
 * ARGV: token, now, expires_at, ttl, response. A response past its retention
 * is gone, whether or not Redis has removed the key yet, so a claim cannot
 * bring it back.
 */
const completeScript = () =>
  Redis.script(
    (
      key: string,
      token: string,
      now: string,
      expiresAt: string,
      ttl: string,
      response: string,
    ) => [key, token, now, expiresAt, ttl, response],
    {
      numberOfKeys: 1,
      lua: `
local entry = redis.call("HMGET", KEYS[1], "token", "expires_at", "response")
if entry[1] ~= ARGV[1] then return "void" end
if entry[3] and tonumber(entry[2]) <= tonumber(ARGV[2]) then return "expired" end
redis.call("HSET", KEYS[1], "response", ARGV[5], "expires_at", ARGV[3])
redis.call("PEXPIRE", KEYS[1], ARGV[4])
return "stored"
`,
    },
  ).withReturnType<unknown>();

/** ARGV: token. */
const releaseScript = () =>
  Redis.script((key: string, token: string) => [key, token], {
    numberOfKeys: 1,
    lua: `
local entry = redis.call("HMGET", KEYS[1], "token", "response")
if entry[1] == ARGV[1] and not entry[2] then
  redis.call("DEL", KEYS[1])
  return "released"
end
return "void"
`,
  }).withReturnType<unknown>();

const fail = (cause: unknown) => new IdempotencyStoreError({ cause });

/** The store on the `Redis` service the application provides. */
export const make = Effect.fnUntraced(function* (
  options?: Options,
): Effect.fn.Return<
  IdempotencyStore["Service"],
  never,
  Redis.Redis | SecureRandom.SecureRandom
> {
  const redis = yield* Redis.Redis;
  const random = yield* SecureRandom.SecureRandom;
  const prefix = options?.prefix ?? defaultPrefix;
  const runClaim = redis.eval(claimScript());
  const runComplete = redis.eval(completeScript());
  const runRelease = redis.eval(releaseScript());

  // Built here and not at the top of the module: `IdempotencyStore.ts`
  // imports this file, so its schemas do not exist yet when this one loads.
  const Response = Schema.fromJsonString(Schema.toCodecJson(StoredResponse));
  const encodeResponse = Schema.encodeEffect(Response);
  const decodeClaim = Schema.decodeUnknownEffect(
    Schema.Union([
      Schema.Tuple([Schema.Literal("claimed")]),
      Schema.Tuple([
        Schema.Literal("held"),
        Fingerprint,
        // Empty while the request runs, as no response's JSON is.
        Schema.Union([Schema.Literal(""), Response]),
      ]),
    ]),
  );

  /** The lock is counted from when the request asked. */
  const claim: IdempotencyStore["Service"]["claim"] = Effect.fnUntraced(
    function* ({ fingerprint, key, lockExpiry, scope }) {
      const now = yield* Clock.currentTimeMillis;
      const token = yield* random.uuidV4();
      const lock = Duration.toMillis(lockExpiry);
      const reply = yield* runClaim(
        redisKey(prefix, scope, key),
        fingerprint,
        token,
        millis(now),
        millis(now + lock),
        millis(lock + Duration.toMillis(abandonedAfter)),
      ).pipe(Effect.flatMap(decodeClaim));
      const result: ClaimResult =
        reply[0] === "claimed"
          ? { _tag: "Claimed", claim: { scope, key, token } }
          : reply[2] === ""
            ? { _tag: "InProgress", fingerprint: reply[1] }
            : { _tag: "Completed", fingerprint: reply[1], response: reply[2] };
      return result;
    },
    Effect.mapError(fail),
  );

  const complete: IdempotencyStore["Service"]["complete"] = Effect.fnUntraced(
    function* (claim, response, retention) {
      const now = yield* Clock.currentTimeMillis;
      const kept = Duration.toMillis(retention);
      yield* runComplete(
        redisKey(prefix, claim.scope, claim.key),
        claim.token,
        millis(now),
        millis(now + kept),
        millis(kept),
        yield* encodeResponse(response),
      );
    },
    Effect.mapError(fail),
  );

  const release: IdempotencyStore["Service"]["release"] = (claim) =>
    runRelease(redisKey(prefix, claim.scope, claim.key), claim.token).pipe(
      Effect.asVoid,
      Effect.mapError(fail),
    );

  return { claim, complete, release };
});
