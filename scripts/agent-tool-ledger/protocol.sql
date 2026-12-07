-- Session-local prepared statements. Bind arguments through the database driver
-- in applications; never interpolate tenant IDs or result references.
-- Claim: returns a row only if the caller acquires a new attempt.
PREPARE agent_claim (STRING, UUID, STRING, UUID, INT8) AS
INSERT INTO agent_tool_calls (tenant_id, call_id, fingerprint, state, attempt_token, lease_until)
SELECT $1, $2, $3, 'running', $4, now() + $5 * INTERVAL '1 millisecond'
WHERE $5 BETWEEN 1 AND 3600000
ON CONFLICT (tenant_id, call_id) DO UPDATE SET
    attempt_token = excluded.attempt_token,
    lease_until = excluded.lease_until
WHERE agent_tool_calls.fingerprint = excluded.fingerprint
    AND agent_tool_calls.state = 'running'
    AND agent_tool_calls.lease_until <= now()
    AND agent_tool_calls.attempt_token != excluded.attempt_token
RETURNING tenant_id, call_id, attempt_token, lease_until;

-- Inspect only if the caller has independently authenticated the tenant.
-- Compare fingerprint before exposing any cached result.
PREPARE agent_inspect (STRING, UUID, STRING) AS
SELECT state, lease_until, result_ref
FROM agent_tool_calls
WHERE tenant_id = $1 AND call_id = $2 AND fingerprint = $3;

-- Complete and insert the outbox event in one serializable SQL statement.
-- A displaced or expired attempt cannot transition the call.
PREPARE agent_complete (STRING, UUID, STRING, UUID, STRING) AS
WITH completed AS (
    UPDATE agent_tool_calls SET
        state = 'complete',
        result_ref = $5,
        completed_at = now()
    WHERE tenant_id = $1 AND call_id = $2 AND fingerprint = $3
        AND state = 'running' AND attempt_token = $4 AND lease_until > now()
    RETURNING tenant_id, call_id, result_ref
)
INSERT INTO agent_tool_outbox (tenant_id, call_id, result_ref)
SELECT tenant_id, call_id, result_ref FROM completed
RETURNING tenant_id, call_id;

-- Poll a bounded page. Multiple publishers may see the same event; consumers
-- must deduplicate by (tenant_id, call_id). Acknowledge only after publish.
PREPARE agent_poll (INT8) AS
SELECT tenant_id, call_id, result_ref
FROM agent_tool_outbox WHERE published_at IS NULL
ORDER BY created_at, tenant_id, call_id
LIMIT greatest(0, least($1, 100));

PREPARE agent_ack (STRING, UUID) AS
UPDATE agent_tool_outbox SET published_at = now()
WHERE tenant_id = $1 AND call_id = $2 AND published_at IS NULL;
