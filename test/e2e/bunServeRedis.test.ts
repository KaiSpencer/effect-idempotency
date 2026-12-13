/**
 * What a client sees when the keys are in Redis: every scenario of
 * `scenarios.ts` on `IdempotencyStore.layerRedis` as an application provides
 * it, then what only a shared store makes possible.
 */
import { redisUrl, sharedStore, storeLayer } from "../support/redisBackend.ts";
import { reportMissingServer } from "../support/sqlBackends.ts";
import { serve } from "./bunServer.ts";
import { idempotencyScenarios } from "./scenarios.ts";
import { sharedStoreScenarios } from "./sharedStoreScenarios.ts";
import { unstorableScenarios } from "./unstorableScenarios.ts";

reportMissingServer("Redis", "TEST_REDIS_URL");

if (redisUrl !== undefined) {
  const url = redisUrl;
  idempotencyScenarios("Bun.serve with layerRedis", serve(storeLayer(url)));
  unstorableScenarios(
    "Bun.serve with layerRedis",
    (options) => serve(storeLayer(url), options),
    30_000,
  );
  sharedStoreScenarios("layerRedis", sharedStore(url), 30_000);
}
