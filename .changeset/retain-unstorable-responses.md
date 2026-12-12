---
"effect-idempotency": minor
---

Add `unstorableResponse: "retain"`, an option of `Idempotency.layer` that keeps the key of a request that succeeded with a response the middleware does not store: one over `maxStoredBytes`, or whose body is a file or form data. A retry is answered `410` with the new `IdempotencyKeyResponseUnavailable` problem for the `retention`, after the `422` and `409` checks, and the handler does not run again. A streamed response is read to the end first, and its key is kept only if the stream ends.

The default, `"release"`, is unchanged. The record is a `StoredResponse` with an optional `notStored` field, so stores need no migration. Its other fields are the `410` problem, so an earlier version, or a store that drops the field, replays that problem and never an empty success.

`IdempotencyKeyResponseUnavailable` joins `Idempotency.errors`, so every endpoint with the middleware documents a `410` in OpenAPI and a typed client has one more error to handle. A middleware declared by hand with the four errors of before must add it to be provided by `Idempotency.layer`.
