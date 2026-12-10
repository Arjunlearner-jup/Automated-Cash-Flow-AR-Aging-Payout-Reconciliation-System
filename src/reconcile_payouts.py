
from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

from src.enrich_finance import EnrichFinanceResult


# ============================================================
# CONFIGURATION
# ============================================================

RECONCILIATION_TOLERANCE = 0.01


# ============================================================
# RESULT STRUCTURE
# ============================================================

@dataclass
class ReconcilePayoutsResult:
    fact_order_payment_reconciliation_df: pd.DataFrame
    fact_order_summary_df: pd.DataFrame
    reconciliation_exceptions_df: pd.DataFrame


# ============================================================
# RECONCILIATION
# ============================================================

def run_reconcile_payouts(
    enrich_result: EnrichFinanceResult,
) -> ReconcilePayoutsResult:

    order_df = enrich_result.fact_order_summary_df.copy()

    if order_df.empty:
        empty_df = pd.DataFrame()

        return ReconcilePayoutsResult(
            fact_order_payment_reconciliation_df=empty_df,
            fact_order_summary_df=empty_df,
            reconciliation_exceptions_df=empty_df,
        )

    required_columns = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "has_item_records",
        "has_payment_records",
        "total_order_items_value",
        "total_payment_value",
        "item_payment_difference",
        "reconciliation_status",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in order_df.columns
    ]

    if missing_columns:
        raise ValueError(
            "Order summary is missing required columns: "
            f"{missing_columns}"
        )

    # --------------------------------------------------------
    # BUILD ORDER-LEVEL RECONCILIATION
    # --------------------------------------------------------

    reconciliation_df = order_df[
        required_columns
    ].copy()

    reconciliation_df = reconciliation_df.rename(
        columns={
            "total_order_items_value": "expected_order_value",
            "total_payment_value": "actual_payment_value",
        }
    )

    reconciliation_df["expected_order_value"] = (
        pd.to_numeric(
            reconciliation_df["expected_order_value"],
            errors="coerce",
        )
    )

    reconciliation_df["actual_payment_value"] = (
        pd.to_numeric(
            reconciliation_df["actual_payment_value"],
            errors="coerce",
        )
    )

    reconciliation_df["payment_item_variance"] = (
        reconciliation_df["actual_payment_value"].fillna(0)
        - reconciliation_df["expected_order_value"].fillna(0)
    ).round(2)

    # --------------------------------------------------------
    # DETERMINE RECONCILIATION STATUS
    # --------------------------------------------------------

    reconciliation_df["recon_status"] = "MATCHED"

    no_items = (
        ~reconciliation_df["has_item_records"].fillna(False)
    )

    no_payments = (
        ~reconciliation_df["has_payment_records"].fillna(False)
    )

    reconciliation_df.loc[
        no_items & no_payments,
        "recon_status",
    ] = "MISSING_ITEMS_AND_PAYMENTS"

    reconciliation_df.loc[
        no_items & ~no_payments,
        "recon_status",
    ] = "MISSING_ITEMS"

    reconciliation_df.loc[
        ~no_items & no_payments,
        "recon_status",
    ] = "MISSING_PAYMENTS"

    both_available = (
        ~no_items & ~no_payments
    )

    mismatch = (
        reconciliation_df["payment_item_variance"].abs()
        > RECONCILIATION_TOLERANCE
    )

    reconciliation_df.loc[
        both_available & mismatch,
        "recon_status",
    ] = "VALUE_MISMATCH"

    reconciliation_df["recon_match"] = (
        reconciliation_df["recon_status"] == "MATCHED"
    )

    # --------------------------------------------------------
    # VALIDATED FINANCIAL VALUES
    #
    # Original payment values remain unchanged.
    # Only matched orders enter validated payment KPIs.
    # --------------------------------------------------------

    reconciliation_df["validated_payment_value"] = (
        reconciliation_df["actual_payment_value"]
        .where(
            reconciliation_df["recon_match"],
            0,
        )
        .fillna(0)
        .round(2)
    )

    reconciliation_df["excluded_payment_value"] = (
        reconciliation_df["actual_payment_value"]
        .where(
            ~reconciliation_df["recon_match"],
            0,
        )
        .fillna(0)
        .round(2)
    )

    reconciliation_df["payment_analytics_status"] = (
        reconciliation_df["recon_match"]
        .map({
            True: "VALIDATED",
            False: "EXCLUDED_PENDING_VERIFICATION",
        })
    )

    # --------------------------------------------------------
    # EXCEPTION EXPLANATIONS
    # --------------------------------------------------------

    explanation_map = {
        "MATCHED": (
            "Payment total matches item price plus freight."
        ),
        "MISSING_ITEMS": (
            "Payment records exist but item records are missing. "
            "Payment excluded from validated financial analytics."
        ),
        "MISSING_PAYMENTS": (
            "Item records exist but payment records are missing."
        ),
        "MISSING_ITEMS_AND_PAYMENTS": (
            "Both item and payment records are missing."
        ),
        "VALUE_MISMATCH": (
            "Payment total differs from item price plus freight. "
            "Cause unverified; payment excluded from validated "
            "financial analytics."
        ),
    }

    reconciliation_df["exception_notes"] = (
        reconciliation_df["recon_status"].map(
            explanation_map
        )
    )

    # --------------------------------------------------------
    # ADD VALIDATED VALUES TO ORDER SUMMARY
    # --------------------------------------------------------

    validated_map = reconciliation_df.set_index(
        "order_id"
    )["validated_payment_value"]

    excluded_map = reconciliation_df.set_index(
        "order_id"
    )["excluded_payment_value"]

    analytics_status_map = reconciliation_df.set_index(
        "order_id"
    )["payment_analytics_status"]

    order_df["validated_payment_value"] = (
        order_df["order_id"]
        .map(validated_map)
        .fillna(0)
        .round(2)
    )

    order_df["excluded_payment_value"] = (
        order_df["order_id"]
        .map(excluded_map)
        .fillna(0)
        .round(2)
    )

    order_df["payment_analytics_status"] = (
        order_df["order_id"]
        .map(analytics_status_map)
    )

    # A payment is eligible only when item and payment records are both
    # present and the order-level values reconcile within the stated tolerance.
    order_df["is_payment_analytics_eligible"] = (
        order_df["payment_analytics_status"] == "VALIDATED"
    )
    order_df["payment_analytics_eligible_order_count"] = (
        order_df["is_payment_analytics_eligible"].astype("int64")
    )
    order_df["payment_analytics_excluded_order_count"] = (
        (~order_df["is_payment_analytics_eligible"]).astype("int64")
    )
    order_df["validated_payment_order_value"] = (
        order_df["validated_payment_value"]
    )
    order_df["excluded_payment_order_value"] = (
        order_df["excluded_payment_value"]
    )

    # Control totals: original payment value must be partitioned exactly
    # between validated and excluded values, without modifying source amounts.
    original_total = pd.to_numeric(
        order_df["total_payment_value"], errors="coerce"
    ).fillna(0).sum().round(2)
    partition_total = (
        order_df["validated_payment_value"].sum()
        + order_df["excluded_payment_value"].sum()
    ).round(2)
    if abs(original_total - partition_total) > 0.01:
        raise AssertionError(
            "Validated + excluded payment values do not equal original payment total."
        )

    # --------------------------------------------------------
    # SORT RECONCILIATION
    # --------------------------------------------------------

    reconciliation_df = reconciliation_df.sort_values(
        by=[
            "recon_match",
            "payment_item_variance",
        ],
        ascending=[
            True,
            False,
        ],
    ).reset_index(drop=True)

    # --------------------------------------------------------
    # EXCEPTION RECORDS
    # --------------------------------------------------------

    exceptions_df = reconciliation_df.loc[
        ~reconciliation_df["recon_match"]
    ].copy()

    return ReconcilePayoutsResult(
        fact_order_payment_reconciliation_df=reconciliation_df,
        fact_order_summary_df=order_df,
        reconciliation_exceptions_df=exceptions_df,
    )


# ============================================================
# SCRIPT EXECUTION
# ============================================================

if __name__ == "__main__":

    from src.ingest import run_ingest
    from src.enrich_finance import run_enrich_finance

    ingest_result = run_ingest()

    enrich_result = run_enrich_finance(
        ingest_result
    )

    result = run_reconcile_payouts(
        enrich_result
    )

    reconciliation_df = (
        result.fact_order_payment_reconciliation_df
    )

    print("\n========== OLIST ORDER-PAYMENT RECONCILIATION ==========")

    print(
        f"Orders assessed: "
        f"{len(reconciliation_df):,}"
    )

    print(
        f"Matched orders: "
        f"{reconciliation_df['recon_match'].sum():,}"
    )

    print(
        f"Exception orders: "
        f"{len(result.reconciliation_exceptions_df):,}"
    )

    print("\nReconciliation status:")

    print(
        reconciliation_df[
            "recon_status"
        ].value_counts().to_string()
    )

    print("\n========== FINANCIAL VALUE SUMMARY ==========")

    print(
        "Total expected order value: "
        f"R$ {reconciliation_df['expected_order_value'].sum():,.2f}"
    )

    print(
        "Original recorded payment value: "
        f"R$ {reconciliation_df['actual_payment_value'].sum():,.2f}"
    )

    print(
        "Validated payment value: "
        f"R$ {reconciliation_df['validated_payment_value'].sum():,.2f}"
    )

    print(
        "Excluded payment value: "
        f"R$ {reconciliation_df['excluded_payment_value'].sum():,.2f}"
    )

    print(
        "Raw payment-item variance: "
        f"R$ {reconciliation_df['payment_item_variance'].sum():,.2f}"
    )

    print("\n========== TARGET ORDER CHECK ==========")

    target_order_id = "ce6d150fb29ada17d2082f4847107665"

    target = reconciliation_df.loc[
        reconciliation_df["order_id"] == target_order_id
    ]

    if not target.empty:
        print(
            target[
                [
                    "order_id",
                    "expected_order_value",
                    "actual_payment_value",
                    "payment_item_variance",
                    "validated_payment_value",
                    "excluded_payment_value",
                    "payment_analytics_status",
                    "recon_status",
                ]
            ].to_string(index=False)
        )

    print("========================================================")
