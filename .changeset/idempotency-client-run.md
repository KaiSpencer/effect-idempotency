---
"effect-idempotency": patch
---

Add `IdempotencyClient`, the client side. `IdempotencyClient.run` makes one key per operation, passes it to the call, and retries the call with the same key, on a bounded backoff, when the server answers `IdempotencyKeyInProgress` or the connection fails before the answer arrives. `IdempotencyClient.layer` provides the client half of an idempotency middleware: a call is retried only when its request went through it with the operation's key, and its body is empty or bytes, so an endpoint without the middleware, a stream, form data, and every other error, `422` and an endpoint's own `409` included, are returned on the first attempt. Pass `key` to resume an operation with a key kept from before, and make one with `IdempotencyClient.makeKey`.
