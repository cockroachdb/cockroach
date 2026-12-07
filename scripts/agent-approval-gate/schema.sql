-- Dedicated schema for a single-use approval gate. Trusted issuer only.
CREATE TABLE agent_approvals (
    tenant_id STRING NOT NULL,
    approval_id UUID NOT NULL,
    action_digest STRING NOT NULL CHECK (length(action_digest) = 64),
    approved_by STRING NOT NULL CHECK (length(approved_by) > 0),
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_by UUID,
    consumed_at TIMESTAMPTZ,
    revoked BOOL NOT NULL DEFAULT false,
    PRIMARY KEY (tenant_id, approval_id),
    CHECK ((consumed_by IS NULL) = (consumed_at IS NULL))
);

-- The action ID is a stable, unique execution intent. A replay for the same
-- intent returns the committed grant even after expiry, never a fresh grant.
PREPARE consume_approval (STRING, UUID, STRING, UUID) AS
UPDATE agent_approvals
SET consumed_by = $4, consumed_at = coalesce(consumed_at, statement_timestamp())
WHERE tenant_id = $1 AND approval_id = $2 AND action_digest = $3
  AND ((consumed_by = $4) OR
       (consumed_by IS NULL AND NOT revoked AND expires_at > statement_timestamp()))
RETURNING tenant_id, approval_id, action_digest, consumed_by, consumed_at;

PREPARE revoke_approval (STRING, UUID) AS
UPDATE agent_approvals SET revoked = true
WHERE tenant_id = $1 AND approval_id = $2 AND consumed_by IS NULL
RETURNING approval_id;
