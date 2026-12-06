-- Phase 3: durable trade queue, account identity and worker leases.
-- Expired worker leases are quarantined, never blindly retried.

BEGIN;

CREATE TABLE IF NOT EXISTS trade_queue (
    id UUID PRIMARY KEY,
    execution_order_id UUID NOT NULL REFERENCES smallcase_execution_orders(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    execution_run_id UUID REFERENCES smallcase_execution_runs(id) ON DELETE SET NULL,
    investment_id UUID REFERENCES user_smallcase_investments(id) ON DELETE SET NULL,
    broker_connection_id UUID REFERENCES user_broker_connections(id) ON DELETE SET NULL,
    asset_id UUID REFERENCES assets(id) ON DELETE SET NULL,
    symbol VARCHAR(50) NOT NULL,
    side VARCHAR(20),
    quantity NUMERIC(18, 8),
    weight_change NUMERIC(12, 6),
    priority VARCHAR(20) NOT NULL DEFAULT 'normal',
    status VARCHAR(30) NOT NULL DEFAULT 'queued',
    queued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    scheduled_execution_at TIMESTAMPTZ NOT NULL,
    broker_type VARCHAR(50),
    execution_mode VARCHAR(10) NOT NULL DEFAULT 'paper',
    order_type VARCHAR(20) NOT NULL DEFAULT 'market',
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    batch_id UUID,
    execution_started_at TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ,
    last_attempt_at TIMESTAMPTZ,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    broker_order_id VARCHAR(255),
    execution_completed_at TIMESTAMPTZ,
    execution_payload JSONB,
    error_message TEXT,
    cancellation_reason VARCHAR(255),
    cancelled_at TIMESTAMPTZ
);

-- Upgrade deployments that already created trade_queue outside migrations.
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS execution_run_id UUID;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS investment_id UUID;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS broker_connection_id UUID;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS asset_id UUID;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS weight_change NUMERIC(12, 6);
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS execution_mode VARCHAR(10) DEFAULT 'paper';
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS order_type VARCHAR(20) DEFAULT 'market';
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS broker_order_id VARCHAR(255);
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS execution_payload JSONB;
ALTER TABLE trade_queue ADD COLUMN IF NOT EXISTS error_message TEXT;

-- The legacy queue stored weight-change percentages in quantity.
-- Preserve that intent as an explicitly named field; the worker recalculates
-- executable quantity from a fresh broker quote at execution time.
UPDATE trade_queue
SET weight_change = COALESCE(weight_change, quantity, 0)
WHERE weight_change IS NULL;

ALTER TABLE trade_queue ALTER COLUMN quantity DROP NOT NULL;
ALTER TABLE trade_queue ALTER COLUMN weight_change SET NOT NULL;
ALTER TABLE trade_queue ALTER COLUMN status TYPE VARCHAR(30);

ALTER TABLE trade_queue DROP CONSTRAINT IF EXISTS trade_queue_status_check;
ALTER TABLE trade_queue DROP CONSTRAINT IF EXISTS ck_trade_queue_status;
ALTER TABLE trade_queue
    ADD CONSTRAINT ck_trade_queue_status
    CHECK (status IN (
        'queued', 'batched', 'executing', 'submitted', 'partially_filled',
        'partially_filled_terminal', 'executed', 'failed', 'skipped',
        'reconciliation_required', 'cancelled'
    )) NOT VALID;
ALTER TABLE trade_queue VALIDATE CONSTRAINT ck_trade_queue_status;

-- Legacy queue writers did not guarantee one row per execution order.
-- Preserve duplicates, but quarantine all duplicate active rows except one
-- (prefer the row that already has a broker order id). Never auto-retry them.
WITH ranked_active_rows AS (
    SELECT
        id,
        ROW_NUMBER() OVER (
            PARTITION BY execution_order_id
            ORDER BY (broker_order_id IS NOT NULL) DESC, queued_at ASC, id ASC
        ) AS row_number
    FROM trade_queue
    WHERE status IN ('queued', 'batched', 'executing', 'submitted', 'partially_filled')
)
UPDATE trade_queue AS queue_row
SET status = 'reconciliation_required',
    error_message = COALESCE(
        queue_row.error_message,
        'Duplicate legacy queue row. Manual broker reconciliation required; automatic retry disabled.'
    ),
    lease_expires_at = NULL,
    execution_completed_at = NOW()
FROM ranked_active_rows
WHERE queue_row.id = ranked_active_rows.id
  AND ranked_active_rows.row_number > 1;

DROP INDEX IF EXISTS ux_trade_queue_execution_order;
CREATE UNIQUE INDEX IF NOT EXISTS ux_trade_queue_execution_order_active
    ON trade_queue (execution_order_id)
    WHERE status IN ('queued', 'batched', 'executing', 'submitted', 'partially_filled');

CREATE INDEX IF NOT EXISTS ix_trade_queue_due
    ON trade_queue (status, scheduled_execution_at, queued_at)
    WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS ix_trade_queue_batch
    ON trade_queue (batch_id, status);
CREATE INDEX IF NOT EXISTS ix_trade_queue_broker_order
    ON trade_queue (broker_connection_id, broker_order_id)
    WHERE broker_order_id IS NOT NULL;

COMMIT;
