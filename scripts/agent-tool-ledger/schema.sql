-- Apply in a dedicated database, using a migration role.
CREATE TABLE IF NOT EXISTS agent_tool_calls (
    tenant_id STRING NOT NULL,
    call_id UUID NOT NULL,
    fingerprint STRING NOT NULL CHECK (length(fingerprint) = 64),
    state STRING NOT NULL CHECK (state IN ('running', 'complete')),
    attempt_token UUID NOT NULL,
    lease_until TIMESTAMPTZ NOT NULL,
    result_ref STRING,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, call_id),
    CHECK ((state = 'running' AND result_ref IS NULL AND completed_at IS NULL)
        OR (state = 'complete' AND result_ref IS NOT NULL AND completed_at IS NOT NULL)),
    CHECK (result_ref IS NULL OR length(result_ref) <= 4096)
);

CREATE TABLE IF NOT EXISTS agent_tool_outbox (
    tenant_id STRING NOT NULL,
    call_id UUID NOT NULL,
    result_ref STRING NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, call_id),
    FOREIGN KEY (tenant_id, call_id) REFERENCES agent_tool_calls (tenant_id, call_id),
    CHECK (length(result_ref) <= 4096)
);

CREATE INDEX IF NOT EXISTS agent_tool_outbox_pending
ON agent_tool_outbox (created_at, tenant_id, call_id)
WHERE published_at IS NULL;
