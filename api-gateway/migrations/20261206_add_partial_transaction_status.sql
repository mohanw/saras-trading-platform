-- Saras Trading Platform - Phase 1 execution safety
-- Adds the partial-fill state to the transaction lifecycle.
-- Run once against the API gateway PostgreSQL database before deploying
-- the model change. Existing transaction rows remain unchanged.

BEGIN;

ALTER TABLE trading_transactions
    DROP CONSTRAINT IF EXISTS check_status;

ALTER TABLE trading_transactions
    ADD CONSTRAINT check_status
    CHECK (status IN ('pending', 'partial', 'executed', 'cancelled', 'failed'))
    NOT VALID;

ALTER TABLE trading_transactions
    VALIDATE CONSTRAINT check_status;

COMMIT;
