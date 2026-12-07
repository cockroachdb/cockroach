-- Run after schema.sql and protocol.sql, in the same SQL session.
EXECUTE agent_claim('a', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000011', 60000);
EXECUTE agent_claim('a', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000012', 60000);
SELECT CASE WHEN count(*) = 1 THEN 1 ELSE crdb_internal.force_error('XX000', 'duplicate claim replaced live owner') END
FROM agent_tool_calls WHERE tenant_id = 'a' AND attempt_token = '00000000-0000-0000-0000-000000000011';
-- Simulate expiry without sleeping.
UPDATE agent_tool_calls SET lease_until = now() - INTERVAL '1 second' WHERE tenant_id = 'a';
EXECUTE agent_claim('a', '00000000-0000-0000-0000-000000000001', repeat('b', 64), '00000000-0000-0000-0000-000000000012', 60000);
SELECT CASE WHEN count(*) = 1 THEN 1 ELSE crdb_internal.force_error('XX000', 'different request acquired call') END
FROM agent_tool_calls WHERE tenant_id = 'a' AND fingerprint = repeat('a', 64) AND attempt_token = '00000000-0000-0000-0000-000000000011';
EXECUTE agent_claim('a', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000012', 60000);
EXECUTE agent_complete('a', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000011', 'stale');
SELECT CASE WHEN count(*) = 0 THEN 1 ELSE crdb_internal.force_error('XX000', 'stale owner emitted event') END FROM agent_tool_outbox;
EXECUTE agent_complete('a', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000012', 'fresh');
EXECUTE agent_complete('a', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000012', 'duplicate');
SELECT CASE WHEN count(*) = 1 THEN 1 ELSE crdb_internal.force_error('XX000', 'incorrect completion') END
FROM agent_tool_calls WHERE tenant_id = 'a' AND state = 'complete' AND result_ref = 'fresh';
SELECT CASE WHEN count(*) = 1 THEN 1 ELSE crdb_internal.force_error('XX000', 'incorrect outbox event') END
FROM agent_tool_outbox WHERE tenant_id = 'a' AND result_ref = 'fresh' AND published_at IS NULL;
EXECUTE agent_ack('a', '00000000-0000-0000-0000-000000000001');
EXECUTE agent_ack('a', '00000000-0000-0000-0000-000000000001');
SELECT CASE WHEN count(*) = 0 THEN 1 ELSE crdb_internal.force_error('XX000', 'acked event still pending') END FROM agent_tool_outbox WHERE published_at IS NULL;
EXECUTE agent_claim('b', '00000000-0000-0000-0000-000000000001', repeat('a', 64), '00000000-0000-0000-0000-000000000013', 60000);
SELECT CASE WHEN count(*) = 1 THEN 1 ELSE crdb_internal.force_error('XX000', 'tenant b claim failed') END FROM agent_tool_calls WHERE tenant_id = 'b' AND state = 'running';
