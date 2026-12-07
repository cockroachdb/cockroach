# Transactional agent tool ledger and outbox

Executable SQL reference for an agent runtime backed by CockroachDB. This is not a new database engine feature. Use a dedicated database and roles.

```sh
cat scripts/agent-tool-ledger/schema.sql scripts/agent-tool-ledger/protocol.sql scripts/agent-tool-ledger/test.sql | cockroach sql --url "$DATABASE_URL" --set=errexit=true
```

Use a disposable empty database for tests. Keep the same session for PREPARE and EXECUTE. Applications can bind the prepared SQL directly through a driver.

## Protocol
1. Authenticate the tenant; canonicalize the tool request and compute its SHA-256 fingerprint. Generate a fresh attempt UUID.
2. Claim the logical call ID. Only a committed returned row authorizes work. An empty result means no acquisition; inspect the same fingerprint to reconcile a completion or live lease. A different fingerprint must not be treated as success.
3. Perform remote work outside the SQL transaction, with a downstream idempotency key if it has side effects. If the claim response is ambiguous, reconcile ownership and do not blindly execute.
4. Complete using the current attempt UUID, only while its database-clock lease remains live. One SQL statement commits the completion and outbox event together. If the completion response is ambiguous, inspect the ledger before retrying.
5. Poll up to 100 pending events, publish, then acknowledge. Publish is at-least-once; deduplicate consumers using tenant/call ID. A trusted relay may publish duplicates after crash or concurrent polling.

Use serializable isolation (default); handle SQLSTATE 40001 by retrying the SQL transaction with the same logical request, never by repeating remote work inside a transaction retry closure. Ambiguous commit responses are not equivalent to serialization failures. The ledger protects database transitions, not external exactly-once effects. Leases can expire while work runs; downstream fencing/idempotency remains necessary. Retention is deliberately explicit: delete only published outbox rows and associated completed calls after all retry windows, with transactional cleanup; premature deletion permits reuse. This example has no cleanup daemon, cross-region performance measurements or external publisher. Never store secrets or raw tool output; use authorized result references. Tenant predicates are not access control; enforce isolation with roles, row policies or separate databases. The polling relay must be trusted across tenants.
