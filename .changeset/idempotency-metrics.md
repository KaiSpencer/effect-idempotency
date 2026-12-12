---
"effect-idempotency": patch
---

Record metrics and spans. The middleware counts each request by what it did with it (claimed, replayed, in progress, mismatch, missing or invalid key, store error), each response of a handler that ran by whether it was stored and why not (an error status, an unstorable body, over `maxStoredBytes`, a stream that failed or was abandoned, a store error), and each request that held its key longer than `lockExpiry`. Each store call is timed and runs in a span of its own, and the request's span gets the outcome. The new `IdempotencyMetrics` module exports the metrics. No key, scope, path or body is ever recorded.
