
-- ============================================================
-- OLIST ORDER-TO-PAYMENT RECONCILIATION DATABASE
-- ============================================================

CREATE DATABASE IF NOT EXISTS olist_order_payment_engine
CHARACTER SET utf8mb4
COLLATE utf8mb4_unicode_ci;

USE olist_order_payment_engine;


-- ============================================================
-- PIPELINE EXECUTION HISTORY
-- ============================================================

CREATE TABLE IF NOT EXISTS pipeline_run_log (
    run_id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,

    run_started_at DATETIME NOT NULL,
    run_completed_at DATETIME NOT NULL,

    raw_rows_read BIGINT NOT NULL DEFAULT 0,
    clean_rows_used BIGINT NOT NULL DEFAULT 0,
    quarantined_rows_count BIGINT NOT NULL DEFAULT 0,

    orders_loaded BIGINT NOT NULL DEFAULT 0,
    payments_loaded BIGINT NOT NULL DEFAULT 0,
    order_items_loaded BIGINT NOT NULL DEFAULT 0,
    reconciliations_loaded BIGINT NOT NULL DEFAULT 0,

    verification_passed BOOLEAN NOT NULL DEFAULT FALSE,
    status_message VARCHAR(255)
) ENGINE=InnoDB;
