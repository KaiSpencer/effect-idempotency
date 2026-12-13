/**
 * What a client sees when the keys are in a database. First every scenario of
 * `scenarios.ts`, on `IdempotencyStore.layerSql` as an application provides
 * it. Then what only a shared store makes possible, from
 * `sharedStoreScenarios.ts`.
 */
import { Effect } from "effect";
import {
  backends,
  layerSqlOn,
  reportMissingSqlServers,
} from "../support/sqlBackends.ts";
import { serve } from "./bunServer.ts";
import { idempotencyScenarios } from "./scenarios.ts";
import { sharedStoreScenarios } from "./sharedStoreScenarios.ts";
import { unstorableScenarios } from "./unstorableScenarios.ts";

reportMissingSqlServers();

for (const backend of backends) {
  idempotencyScenarios(
    `Bun.serve with layerSql on ${backend.name}`,
    serve(layerSqlOn(backend)),
  );
  unstorableScenarios(
    `Bun.serve with layerSql on ${backend.name}`,
    (options) => serve(layerSqlOn(backend), options),
    backend.timeout,
  );

  sharedStoreScenarios(
    `layerSql on ${backend.name}`,
    Effect.map(backend.database, (database) => layerSqlOn(backend, database)),
    backend.timeout,
  );
}
