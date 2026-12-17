from __future__ import annotations

import argparse
import sys
import traceback
from pathlib import Path

import config

from src.ingest import run_ingest
from src.enrich_finance import run_enrich_finance
from src.reconcile_payouts import run_reconcile_payouts
from src.load_mysql import run_load_mysql


# ============================================================
# COMMAND-LINE ARGUMENTS
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Olist Order-to-Payment Reconciliation "
            "and Data Quality System"
        )
    )
    parser.add_argument(
        "--skip-exports",
        action="store_true",
        help="Skip writing processed CSV outputs.",
    )
    parser.add_argument(
        "--skip-mysql",
        action="store_true",
        help="Skip MySQL schema initialization and data loading.",
    )
    parser.add_argument(
        "--skip-pbip",
        action="store_true",
        help="Skip automatic Power BI PBIP report generation.",
    )
    return parser.parse_args()


# ============================================================
# OUTPUT EXPORTS
# ============================================================

def export_pipeline_results(ingest_result, enrich_result, reconcile_result):
    config.ensure_directories()

    report_dir = Path(config.REPORT_DIR)
    report_dir.mkdir(parents=True, exist_ok=True)

    order_summary = reconcile_result.fact_order_summary_df
    required_order_columns = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
    ]

    outputs = {
        "clean_orders.csv": order_summary[required_order_columns],
        "clean_payments.csv": enrich_result.fact_order_payments_df,
        "clean_order_items.csv": enrich_result.fact_order_items_df,
        "customer_summary.csv": enrich_result.dim_customer_df,
        "date_dimension.csv": enrich_result.dim_date_df,
        "order_summary.csv": order_summary,
        "order_payment_reconciliation.csv": (
            reconcile_result.fact_order_payment_reconciliation_df
        ),
        "reconciliation_exceptions.csv": (
            reconcile_result.reconciliation_exceptions_df
        ),
    }

    for filename, dataframe in outputs.items():
        output_path = report_dir / filename
        dataframe.to_csv(output_path, index=False)
        print(f"Exported: {output_path.name} ({len(dataframe):,} rows)")

    print(f"\nQuarantine file: {config.QUARANTINE_CSV_PATH}")


# ============================================================
# PIPELINE SUMMARIES
# ============================================================

def print_ingestion_summary(result):
    print("\n========== INGESTION SUMMARY ==========")
    print(
        f"Orders:       {result.orders_raw_count:,} raw | "
        f"{result.orders_clean_count:,} clean"
    )
    print(
        f"Payments:     {result.payments_raw_count:,} raw | "
        f"{result.payments_clean_count:,} clean"
    )
    print(
        f"Order items:  {result.items_raw_count:,} raw | "
        f"{result.items_clean_count:,} clean"
    )
    print("---------------------------------------")
    print(f"Total raw records:       {result.raw_rows_read:,}")
    print(f"Total clean records:     {result.clean_rows_count:,}")
    print(f"Total quarantined rows:  {result.quarantined_rows_count:,}")
    print("=======================================")


def print_enrichment_summary(result):
    print("\n========== ENRICHMENT SUMMARY ==========")
    print(f"Customer dimension:  {len(result.dim_customer_df):,}")
    print(f"Date dimension:      {len(result.dim_date_df):,}")
    print(f"Order summary:       {len(result.fact_order_summary_df):,}")
    print(f"Payment records:     {len(result.fact_order_payments_df):,}")
    print(f"Order-item records:  {len(result.fact_order_items_df):,}")
    print("========================================")


def print_reconciliation_summary(result):
    reconciliation_df = result.fact_order_payment_reconciliation_df

    print("\n======= ORDER-PAYMENT RECONCILIATION =======")
    print(f"Orders assessed: {len(reconciliation_df):,}")
    print(f"Exceptions:      {len(result.reconciliation_exceptions_df):,}")

    if not reconciliation_df.empty:
        print("\nReconciliation status:")
        print(reconciliation_df["recon_status"].value_counts().to_string())

        print("\nFinancial comparison:")
        print(
            "Expected order value: "
            f"{reconciliation_df['expected_order_value'].sum():,.2f}"
        )
        print(
            "Actual payment value: "
            f"{reconciliation_df['actual_payment_value'].sum():,.2f}"
        )
        print(
            "Net difference:       "
            f"{reconciliation_df['payment_item_variance'].sum():,.2f}"
        )

    print("============================================")


def print_mysql_summary(result):
    print("\n========== MYSQL LOAD SUMMARY ==========")
    print(f"Run ID:              {result.run_id}")
    print(f"Orders loaded:       {result.orders_loaded:,}")
    print(f"Payments loaded:     {result.payments_loaded:,}")
    print(f"Order items loaded:  {result.order_items_loaded:,}")
    print(f"Customers loaded:    {result.customers_loaded:,}")
    print(f"Dates loaded:        {result.dates_loaded:,}")
    print(f"Order summaries:     {result.order_summaries_loaded:,}")
    print(f"Reconciliations:     {result.reconciliations_loaded:,}")
    print(f"Exceptions:          {result.exceptions_loaded:,}")
    print(f"Quarantine rows:     {result.quarantine_rows_loaded:,}")
    print("========================================")



# ============================================================
# POWER BI PBIP GENERATION
# ============================================================

def run_pbip_stage():
    """Generate the PBIP report from the successfully loaded MySQL schema."""
    # Import lazily so ETL-only runs do not require PBIP generator dependencies.
    from src.scaffold_pbip import run_scaffold_pbip

    result = run_scaffold_pbip()
    print("\n========== POWER BI PBIP SUMMARY ==========")
    print(f"PBIP file:       {result.pbip_file}")
    print(f"Semantic model:  {result.semantic_model_dir}")
    print(f"Report folder:   {result.report_dir}")
    print(f"Pages created:   {len(result.pages_created)}")
    print(f"Tables included: {len(result.tables_included)}")
    print("===========================================")
    return result


# ============================================================
# MAIN PIPELINE
# ============================================================

def main() -> int:
    args = parse_args()

    try:
        config.ensure_directories()

        # 1. INGEST
        print("\n=== 1. INGESTING OLIST SOURCE DATA ===")
        ingest_result = run_ingest()
        print_ingestion_summary(ingest_result)

        # 2. ENRICH
        print("\n=== 2. ENRICHING ORDER AND PAYMENT DATA ===")
        enrich_result = run_enrich_finance(ingest_result)
        print_enrichment_summary(enrich_result)

        # 3. RECONCILE
        print("\n=== 3. RECONCILING ORDER PAYMENTS ===")
        reconcile_result = run_reconcile_payouts(enrich_result)
        print_reconciliation_summary(reconcile_result)

        # 5. EXPORT
        if not args.skip_exports:
            print("\n=== 4. EXPORTING PROCESSED DATA ===")
            export_pipeline_results(
                ingest_result,
                enrich_result,
                reconcile_result,
            )
        else:
            print("\nCSV exports skipped.")

        # 6. MYSQL
        mysql_result = None
        if not args.skip_mysql:
            print("\n=== 5. INITIALIZING MYSQL AND LOADING DATA ===")
            print(f"Database: {config.MYSQL_DATABASE}")

            mysql_result = run_load_mysql(
                ingest_result=ingest_result,
                enrich_result=enrich_result,
                reconcile_result=reconcile_result,
                verification_passed=False,
                
            )
            print_mysql_summary(mysql_result)
        else:
            print("\nMySQL loading skipped by command-line option.")

        # 6. POWER BI PBIP GENERATION
        if args.skip_pbip:
            print("\nPower BI PBIP generation skipped by command-line option.")
        elif args.skip_mysql:
            print(
                "\nPower BI PBIP generation skipped because MySQL loading was skipped. "
                "The PBIP generator requires the populated MySQL schema."
            )
        else:
            print("\n=== 6. GENERATING POWER BI PBIP REPORT ===")
            run_pbip_stage()

        # COMPLETION
        print("\n================================================")
        print("PIPELINE FINISHED")
        print("================================================")
        print("Source ingestion:              COMPLETED")
        print("Data enrichment:               COMPLETED")
        print("Order-payment reconciliation:  COMPLETED")
        if not args.skip_mysql:
            print("MySQL loading:                 COMPLETED")
        if not args.skip_mysql and not args.skip_pbip:
            print("Power BI PBIP generation:      COMPLETED")
        
        print(
            "\nNote: Olist source files do not establish actual bank payouts, "
            "processor settlement dates, contractual AR aging or true DSO. "
            "This pipeline does not fabricate those measures."
        )
        print("================================================")

        # The pipeline exit status reflects ETL, reconciliation and loading only.
        return 0

    except Exception as exc:
        print("\n============================================")
        print("PIPELINE FAILED")
        print("============================================")
        print(f"Error: {exc}")
        traceback.print_exc()
        return 1


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    sys.exit(main())
