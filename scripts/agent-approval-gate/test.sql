CREATE TABLE agent_gate_assertions (ok BOOL NOT NULL CHECK (ok));
INSERT INTO agent_approvals (tenant_id,approval_id,action_digest,approved_by,expires_at)
VALUES ('a','00000000-0000-0000-0000-000000000001',repeat('a',64),'reviewer',now()+INTERVAL '1 hour'),
('a','00000000-0000-0000-0000-000000000002',repeat('b',64),'reviewer',now()-INTERVAL '1 hour'),
('a','00000000-0000-0000-0000-000000000003',repeat('c',64),'reviewer',now()+INTERVAL '1 hour');
-- Wrong digest and tenant cannot consume.
EXECUTE consume_approval('a','00000000-0000-0000-0000-000000000001',repeat('x',64),'10000000-0000-0000-0000-000000000001');
EXECUTE consume_approval('b','00000000-0000-0000-0000-000000000001',repeat('a',64),'10000000-0000-0000-0000-000000000001');
INSERT INTO agent_gate_assertions SELECT count(*)=0 FROM agent_approvals WHERE consumed_by IS NOT NULL;
EXECUTE consume_approval('a','00000000-0000-0000-0000-000000000001',repeat('a',64),'10000000-0000-0000-0000-000000000001');
CREATE TABLE first_consumption AS SELECT consumed_at FROM agent_approvals WHERE approval_id='00000000-0000-0000-0000-000000000001';
EXECUTE consume_approval('a','00000000-0000-0000-0000-000000000001',repeat('a',64),'10000000-0000-0000-0000-000000000001');
EXECUTE consume_approval('a','00000000-0000-0000-0000-000000000001',repeat('a',64),'20000000-0000-0000-0000-000000000001');
EXECUTE consume_approval('a','00000000-0000-0000-0000-000000000002',repeat('b',64),'10000000-0000-0000-0000-000000000001');
EXECUTE revoke_approval('a','00000000-0000-0000-0000-000000000003');
EXECUTE consume_approval('a','00000000-0000-0000-0000-000000000003',repeat('c',64),'10000000-0000-0000-0000-000000000001');
INSERT INTO agent_gate_assertions SELECT count(*)=1 FROM agent_approvals WHERE consumed_by IS NOT NULL;
INSERT INTO agent_gate_assertions SELECT count(*)=1 FROM agent_approvals a CROSS JOIN first_consumption f WHERE a.consumed_by='10000000-0000-0000-0000-000000000001' AND a.consumed_at=f.consumed_at;
INSERT INTO agent_gate_assertions SELECT count(*)=1 FROM agent_approvals WHERE revoked AND consumed_by IS NULL;
