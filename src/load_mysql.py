from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Optional

import pandas as pd

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, URL

import config

from src.ingest import (
    IngestResult,
    run_ingest,
)

from src.enrich_finance import (
    EnrichFinanceResult,
    run_enrich_finance,
)

from src.reconcile_payouts import (
    ReconcilePayoutsResult,
    run_reconcile_payouts,
)


# ============================================================
# RESULT
# ============================================================

@dataclass
class LoadMySQLResult:
    run_id: Optional[int]

    orders_loaded: int
    payments_loaded: int
    order_items_loaded: int

    customers_loaded: int
    dates_loaded: int

    order_summaries_loaded: int
    reconciliations_loaded: int

    exceptions_loaded: int
    quarantine_rows_loaded: int

    database_verification_passed: bool


# ============================================================
# DATABASE CONNECTION
# ============================================================

def get_mysql_engine(
    create_db_if_missing: bool = True,
) -> Engine:
    database_name = config.MYSQL_DATABASE

    # URL.create safely handles passwords containing special characters.
    server_url = URL.create(
        drivername="mysql+pymysql",
        username=config.MYSQL_USER,
        password=config.get_mysql_password(),
        host=config.MYSQL_HOST,
        port=int(config.MYSQL_PORT),
        query={"charset": "utf8mb4"},
    )

    if create_db_if_missing:
        server_engine = create_engine(
            server_url,
            pool_pre_ping=True,
        )

        safe_database_name = database_name.replace("`", "``")

        try:
            with server_engine.begin() as connection:
                connection.execute(
                    text(
                        f"""
                        CREATE DATABASE IF NOT EXISTS
                        `{safe_database_name}`
                        CHARACTER SET utf8mb4
                        COLLATE utf8mb4_unicode_ci
                        """
                    )
                )

            print(f"MySQL database ready: {database_name}")

        finally:
            server_engine.dispose()

    database_url = URL.create(
        drivername="mysql+pymysql",
        username=config.MYSQL_USER,
        password=config.get_mysql_password(),
        host=config.MYSQL_HOST,
        port=int(config.MYSQL_PORT),
        database=database_name,
        query={"charset": "utf8mb4"},
    )

    return create_engine(
        database_url,
        pool_pre_ping=True,
    )


# ============================================================
# SCHEMA INITIALIZATION
# ============================================================

def ensure_schema(engine: Engine) -> None:
    schema_path = getattr(
        config,
        "SCHEMA_SQL_PATH",
        Path(config.BASE_DIR) / "schema.sql",
    )

    if not schema_path.exists():
        raise FileNotFoundError(
            f"schema.sql not found at: {schema_path}"
        )

    print(f"\nExecuting database schema: {schema_path}")

    sql_content = schema_path.read_text(encoding="utf-8-sig")

    statements = [
        statement.strip()
        for statement in sql_content.split(";")
        if statement.strip()
    ]

    executed_count = 0

    with engine.begin() as connection:
        for statement in statements:
            normalized = statement.upper().strip()

            # Database creation is handled by get_mysql_engine().
            if normalized.startswith("CREATE DATABASE"):
                continue

            # The engine is already connected to the configured database.
            if normalized.startswith("USE "):
                continue

            connection.execute(text(statement))
            executed_count += 1

    print(
        "Schema initialized successfully. "
        f"Statements executed: {executed_count}"
    )


# ============================================================
# DATAFRAME PREPARATION
# ============================================================

def prepare_dataframe(dataframe: pd.DataFrame) -> pd.DataFrame:
    if dataframe is None:
        return pd.DataFrame()

    result = dataframe.copy()

    if result.empty:
        return result

    # Convert pandas NaN/NaT values to SQL NULL.
    result = result.astype(object).where(pd.notna(result), None)

    return result


# ============================================================
# MYSQL TABLE LOADING
# ============================================================

def load_dataframe(
    dataframe: pd.DataFrame,
    table_name: str,
    connection,
) -> int:
    if dataframe is None:
        print(f"Skipped {table_name}: DataFrame is None.")
        return 0

    if len(dataframe.columns) == 0:
        print(f"Skipped {table_name}: no columns available.")
        return 0

    prepared = prepare_dataframe(dataframe)

    # Full refresh: replace the table with the current processed dataset.
    prepared.to_sql(
        name=table_name,
        con=connection,
        if_exists="replace",
        index=False,
        chunksize=5000,
        method="multi",
    )

    return len(prepared)


# ============================================================
# DATABASE PAYMENT VERIFICATION
# ============================================================

def verify_loaded_payment_data(connection) -> None:
    """
    Verify the payment allocation stored in MySQL.

    Expected allocation:
      - MATCHED records are included in validated payment analytics.
      - Non-MATCHED records are excluded pending verification.

    This verifies the allocation logic in the loaded tables. It does not
    establish why a payment differs from its order value.
    """

    required_summary_columns = {
        "order_id",
        "validated_payment_value",
        "excluded_payment_value",
        "payment_analytics_status",
    }

    required_reconciliation_columns = {
        "order_id",
        "actual_payment_value",
        "recon_status",
    }

    summary_columns = {
        row[0]
        for row in connection.execute(
            text("SHOW COLUMNS FROM fact_order_summary")
        ).fetchall()
    }

    reconciliation_columns = {
        row[0]
        for row in connection.execute(
            text(
                "SHOW COLUMNS FROM fact_order_payment_reconciliation"
            )
        ).fetchall()
    }

    missing_summary = required_summary_columns - summary_columns
    missing_reconciliation = (
        required_reconciliation_columns - reconciliation_columns
    )

    if missing_summary:
        raise RuntimeError(
            "MySQL payment verification failed. "
            "Missing columns in fact_order_summary: "
            f"{sorted(missing_summary)}. "
            "Check reconcile_payouts.py."
        )

    if missing_reconciliation:
        raise RuntimeError(
            "MySQL payment verification failed. "
            "Missing columns in fact_order_payment_reconciliation: "
            f"{sorted(missing_reconciliation)}."
        )

    # Check that every summary order has a corresponding reconciliation row.
    missing_reconciliation_count = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM fact_order_summary AS s
            LEFT JOIN fact_order_payment_reconciliation AS r
                ON s.order_id = r.order_id
            WHERE r.order_id IS NULL
            """
        )
    ).scalar_one()

    if missing_reconciliation_count:
        raise RuntimeError(
            "MySQL payment verification failed: "
            f"{missing_reconciliation_count:,} order-summary records "
            "have no matching reconciliation record."
        )

    # Check validated/excluded amounts against reconciliation status.
    allocation_mismatch_count = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM fact_order_summary AS s
            INNER JOIN fact_order_payment_reconciliation AS r
                ON s.order_id = r.order_id
            WHERE
                ABS(
                    COALESCE(s.validated_payment_value, 0)
                    -
                    CASE
                        WHEN r.recon_status = 'MATCHED'
                        THEN COALESCE(r.actual_payment_value, 0)
                        ELSE 0
                    END
                ) > 0.01
                OR
                ABS(
                    COALESCE(s.excluded_payment_value, 0)
                    -
                    CASE
                        WHEN r.recon_status = 'MATCHED'
                        THEN 0
                        ELSE COALESCE(r.actual_payment_value, 0)
                    END
                ) > 0.01
            """
        )
    ).scalar_one()

    if allocation_mismatch_count:
        raise RuntimeError(
            "MySQL payment verification failed: "
            f"{allocation_mismatch_count:,} payment allocation "
            "mismatches found."
        )

    # Check that the status label agrees with reconciliation status.
    status_mismatch_count = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM fact_order_summary AS s
            INNER JOIN fact_order_payment_reconciliation AS r
                ON s.order_id = r.order_id
            WHERE
                (
                    r.recon_status = 'MATCHED'
                    AND s.payment_analytics_status <> 'VALIDATED'
                )
                OR
                (
                    r.recon_status <> 'MATCHED'
                    AND s.payment_analytics_status
                        <> 'EXCLUDED_PENDING_VERIFICATION'
                )
                OR s.payment_analytics_status IS NULL
            """
        )
    ).scalar_one()

    if status_mismatch_count:
        raise RuntimeError(
            "MySQL payment verification failed: "
            f"{status_mismatch_count:,} payment analytics status "
            "mismatches found."
        )

    # Check that validated + excluded equals the actual payment amount.
    total_mismatch_count = connection.execute(
        text(
            """
            SELECT COUNT(*)
            FROM fact_order_summary AS s
            INNER JOIN fact_order_payment_reconciliation AS r
                ON s.order_id = r.order_id
            WHERE
                ABS(
                    COALESCE(s.validated_payment_value, 0)
                    +
                    COALESCE(s.excluded_payment_value, 0)
                    -
                    COALESCE(r.actual_payment_value, 0)
                ) > 0.01
            """
        )
    ).scalar_one()

    if total_mismatch_count:
        raise RuntimeError(
            "MySQL payment verification failed: "
            f"{total_mismatch_count:,} payment total mismatches found."
        )

    print(
        "MySQL payment verification: PASSED "
        "(allocation, status and totals agree with reconciliation)."
    )


# ============================================================
# PIPELINE RUN LOG
# ============================================================

def ensure_run_log_table(connection) -> None:
    connection.execute(
        text(
            """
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
            ) ENGINE=InnoDB
            """
        )
    )


# ============================================================
# MAIN MYSQL LOAD
# ============================================================

def run_load_mysql(
    ingest_result: IngestResult,
    enrich_result: EnrichFinanceResult,
    reconcile_result: ReconcilePayoutsResult,
    verification_passed: bool = False,
    status_message: str = "COMPLETED",
    init_schema: bool = True,
) -> LoadMySQLResult:

    started_at = datetime.now()

    engine = None
    run_id = None
    loaded_counts = {}
    database_verification_passed = False

    try:
        # ----------------------------------------------------
        # 1. CONNECT TO MYSQL
        # ----------------------------------------------------

        print("\n========== MYSQL INITIALIZATION ==========")

        engine = get_mysql_engine(create_db_if_missing=True)

        # ----------------------------------------------------
        # 2. EXECUTE SCHEMA.SQL
        # ----------------------------------------------------

        if init_schema:
            ensure_schema(engine)

        # ----------------------------------------------------
        # 3. SOURCE DATA
        # ----------------------------------------------------

        orders_df = ingest_result.orders_df
        payments_df = ingest_result.payments_df
        items_df = ingest_result.items_df

        # ----------------------------------------------------
        # 4. ENRICHED DATA
        # ----------------------------------------------------

        dim_customer_df = enrich_result.dim_customer_df
        dim_date_df = enrich_result.dim_date_df

        # IMPORTANT:
        # Use the reconciliation result so the validated/excluded
        # payment fields are loaded into fact_order_summary.
        order_summary_df = reconcile_result.fact_order_summary_df

        order_payments_df = enrich_result.fact_order_payments_df
        order_items_df = enrich_result.fact_order_items_df

        # ----------------------------------------------------
        # 5. RECONCILIATION DATA
        # ----------------------------------------------------

        reconciliation_df = (
            reconcile_result.fact_order_payment_reconciliation_df
        )

        exceptions_df = reconcile_result.reconciliation_exceptions_df

        # ----------------------------------------------------
        # 6. QUARANTINE DATA
        # ----------------------------------------------------

        quarantine_df = ingest_result.quarantine_df

        if quarantine_df is None:
            quarantine_df = pd.DataFrame()

        # ----------------------------------------------------
        # 7. TABLE MAPPING
        # ----------------------------------------------------

        tables = {
            # Original source datasets
            "raw_orders": orders_df,
            "raw_payments": payments_df,
            "raw_order_items": items_df,

            # Dimensions
            "dim_customer": dim_customer_df,
            "dim_date": dim_date_df,

            # Fact tables
            "fact_order_summary": order_summary_df,
            "fact_order_payments": order_payments_df,
            "fact_order_items": order_items_df,

            # Reconciliation
            "fact_order_payment_reconciliation": reconciliation_df,
            "reconciliation_exceptions": exceptions_df,

            # Data quality
            "quarantine_rows": quarantine_df,
        }

        # ----------------------------------------------------
        # 8. LOAD TABLES AND VERIFY
        # ----------------------------------------------------

        print("\n========== MYSQL DATA LOAD ==========")

        with engine.begin() as connection:
            ensure_run_log_table(connection)

            for table_name, dataframe in tables.items():
                count = load_dataframe(
                    dataframe=dataframe,
                    table_name=table_name,
                    connection=connection,
                )

                loaded_counts[table_name] = count

                print(
                    f"{table_name:<45} "
                    f"{count:>10,} rows"
                )

            # ------------------------------------------------
            # 9. VERIFY LOADED PAYMENT DATA
            # ------------------------------------------------

            verify_loaded_payment_data(connection)
            database_verification_passed = True

            final_verification_passed = (
                verification_passed
                and database_verification_passed
            )

            final_status_message = (
                f"{status_message} | MYSQL_VERIFIED"
            )[:255]

            # ------------------------------------------------
            # 10. RECORD PIPELINE EXECUTION
            # ------------------------------------------------

            completed_at = datetime.now()

            connection.execute(
                text(
                    """
                    INSERT INTO pipeline_run_log (
                        run_started_at,
                        run_completed_at,
                        raw_rows_read,
                        clean_rows_used,
                        quarantined_rows_count,
                        orders_loaded,
                        payments_loaded,
                        order_items_loaded,
                        reconciliations_loaded,
                        verification_passed,
                        status_message
                    )
                    VALUES (
                        :started_at,
                        :completed_at,
                        :raw_rows,
                        :clean_rows,
                        :quarantine_rows,
                        :orders,
                        :payments,
                        :items,
                        :reconciliations,
                        :verification,
                        :status
                    )
                    """
                ),
                {
                    "started_at": started_at,
                    "completed_at": completed_at,
                    "raw_rows": ingest_result.raw_rows_read,
                    "clean_rows": ingest_result.clean_rows_count,
                    "quarantine_rows": len(quarantine_df),
                    "orders": loaded_counts.get("raw_orders", 0),
                    "payments": loaded_counts.get("raw_payments", 0),
                    "items": loaded_counts.get("raw_order_items", 0),
                    "reconciliations": loaded_counts.get(
                        "fact_order_payment_reconciliation", 0
                    ),
                    "verification": (
                        1 if final_verification_passed else 0
                    ),
                    "status": final_status_message,
                },
            )

            run_id = connection.execute(
                text("SELECT LAST_INSERT_ID()")
            ).scalar()

        print("\nMySQL data loading completed successfully.")
        print("Database payment verification: PASSED")

    finally:
        if engine is not None:
            engine.dispose()

    # --------------------------------------------------------
    # 11. RETURN RESULTS
    # --------------------------------------------------------

    return LoadMySQLResult(
        run_id=int(run_id) if run_id is not None else None,

        orders_loaded=loaded_counts.get("raw_orders", 0),
        payments_loaded=loaded_counts.get("raw_payments", 0),
        order_items_loaded=loaded_counts.get("raw_order_items", 0),

        customers_loaded=loaded_counts.get("dim_customer", 0),
        dates_loaded=loaded_counts.get("dim_date", 0),

        order_summaries_loaded=loaded_counts.get(
            "fact_order_summary", 0
        ),
        reconciliations_loaded=loaded_counts.get(
            "fact_order_payment_reconciliation", 0
        ),

        exceptions_loaded=loaded_counts.get(
            "reconciliation_exceptions", 0
        ),
        quarantine_rows_loaded=loaded_counts.get(
            "quarantine_rows", 0
        ),

        database_verification_passed=database_verification_passed,
    )


# ============================================================
# STANDALONE EXECUTION
# ============================================================

if __name__ == "__main__":

    print("\nSTARTING OLIST MYSQL LOAD")

    # 1. Ingest
    ingest_result = run_ingest()

    # 2. Enrich
    enrich_result = run_enrich_finance(ingest_result)

    # 3. Reconcile
    reconcile_result = run_reconcile_payouts(enrich_result)

    # 4. Load MySQL
    result = run_load_mysql(
        ingest_result=ingest_result,
        enrich_result=enrich_result,
        reconcile_result=reconcile_result,
        verification_passed=False,
        status_message="LOADED - SOURCE VALIDATION NOT RUN",
    )

    # 5. Print summary
    print("\n========== MYSQL LOAD SUMMARY ==========")

    print(f"Run ID:                  {result.run_id}")
    print(f"Orders:                  {result.orders_loaded:,}")
    print(f"Payments:                {result.payments_loaded:,}")
    print(f"Order items:             {result.order_items_loaded:,}")
    print(f"Customers:               {result.customers_loaded:,}")
    print(f"Dates:                   {result.dates_loaded:,}")
    print(f"Order summaries:         {result.order_summaries_loaded:,}")
    print(f"Reconciliations:         {result.reconciliations_loaded:,}")
    print(f"Exceptions:              {result.exceptions_loaded:,}")
    print(f"Quarantine rows:         {result.quarantine_rows_loaded:,}")
    print(
        "Database verification:  "
        f"{'PASSED' if result.database_verification_passed else 'FAILED'}"
    )
    print("========================================")
