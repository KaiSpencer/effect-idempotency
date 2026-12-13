---
"effect-idempotency": patch
---

Add a Redis store and MySQL support in the SQL store.

`IdempotencyStore.layerRedis` keeps the keys in Redis, through the `Redis` service of `effect/persistence` the application provides, such as `BunRedis.layer` or `NodeRedis.layer`. Each key is one hash, changed only by Lua scripts, so a claim is atomic. Expiry is decided by Effect's `Clock`, as in the other stores; Redis removes a response when its retention is over and an abandoned claim a day after its lock expired, so nothing sweeps. Redis must run with `maxmemory-policy noeviction`.

`IdempotencyStore.layerSql` now also supports MySQL 8.0 or later (tested on 8.4), through `@effect/sql-mysql2`. Its rows are keyed by the SHA-256 of the scope and the key, so keys that MySQL's collations would compare as equal, by case, trailing spaces or Unicode normalization, stay apart. A claim is an upsert and a locking read in one transaction. A claim, completion or release that InnoDB ends as the loser of a deadlock, which it can be against the sweep, is tried again, except inside the application's own transaction.

`Idempotency.layerTransactional` runs on MySQL too. If MySQL ended the handler's transaction, after a deadlock or a statement that defines a table, the response is not stored and the request dies, so a retry runs the handler again.

Neither adds a dependency: the application provides the Redis or MySQL client.
