-- Saras Trading Platform - cumulative broker fill tracking
-- Apply after 20261206_add_partial_transaction_status.sql and before
-- deploying the updated SQLAlchemy model and execution service.

BEGIN;

ALTER TABLE trading_transactions
    ADD COLUMN IF NOT EXISTS filled_quantity NUMERIC(18, 8) NOT NULL DEFAULT 0;

ALTER TABLE trading_transactions
    ADD COLUMN IF NOT EXISTS average_fill_price NUMERIC(15, 8);

ALTER TABLE trading_transactions
    ADD COLUMN IF NOT EXISTS reserved_cash NUMERIC(15, 2) NOT NULL DEFAULT 0;

-- Existing records represent the originally requested quantity. They have no
-- trusted broker fill snapshot in this schema, so leave filled_quantity at 0.
-- The reconciliation worker will populate it from broker-confirmed status.

COMMIT;
