---
"effect-idempotency": patch
---

Add `Idempotency.layerTransactional`, an opt-in mode that runs the handler in a transaction of the application's `SqlClient` and stores its response in that same transaction, on PostgreSQL or SQLite. The handler's database writes and the stored response commit together, or roll back together when the handler fails, its response cannot be stored, or another request has taken the key.
