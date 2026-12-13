---
"effect-idempotency": minor
---

Add per-endpoint options. An endpoint or a group now sets any setting of `Idempotency.layer` for itself with an annotation, as it already could with `Idempotency.FingerprintBody`. For each setting the endpoint's annotation wins, then its group's, then the layer's option, then the default. Defaults are unchanged.

- `Idempotency.RequireKey`: set to `false`, a request without an `Idempotency-Key` runs the handler as if the middleware were not there. A header that is not a valid key is still refused with `400`. Declare the header with `Schema.optional(IdempotencyKey.FromHeader)` too, so OpenAPI and generated clients treat it as optional.
- `Idempotency.Retention`, `Idempotency.LockExpiry` and `Idempotency.MaxStoredBytes`. A retention of zero stores nothing: a concurrent duplicate is still refused with `409`, and a later retry runs the handler again.
- `Idempotency.FingerprintHeaders`: request headers whose values are part of the fingerprint. The values are hashed with SHA-256, with the request's scope and key, before they reach the store. Without any, fingerprints are as before.
- `Idempotency.StoreStatus`: which statuses of a response the handler returns are stored, below 400 by default. A status of 500 or above, the 413, 415 and 426 that `HttpApi` answers itself, and 408, 409, 425 and 429 are never stored, and neither is a response of 400 or above without a body. A predicate that throws stores nothing and releases the key.
- `Idempotency.UnstorableResponse`, for the `unstorableResponse` option. A status `StoreStatus` refuses, and every response under a retention of zero, releases its key whatever it says.

`IdempotencyMetrics` counts a request without a key where it is optional as `skipped`, and a status below 400 that `StoreStatus` refuses, or a response under a retention of zero, as `not_stored`. These are new members of `IdempotencyMetrics.RequestOutcome` and `ResponseOutcome`, which breaks an exhaustive `switch` over either, hence a minor version.

`Idempotency.layer` takes the matching new options `requireKey`, `fingerprintBody`, `fingerprintHeaders` and `storeStatus`. When a value cannot be used, such as a duration that does not parse or a header name that is not a token, the layer fails to build, and an annotation that cannot be used fails the layer of its endpoint's group, so the server does not start.
