
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pandas as pd

import config
from src.ingest import IngestResult, run_ingest


# ============================================================
# RESULT STRUCTURE
# ============================================================

@dataclass
class EnrichFinanceResult:
    dim_customer_df: pd.DataFrame
    dim_date_df: pd.DataFrame

    # Order-level financial summary.
    fact_order_summary_df: pd.DataFrame

    # Preserve the individual transaction grains.
    fact_order_payments_df: pd.DataFrame
    fact_order_items_df: pd.DataFrame

    # Orders requiring reconciliation investigation.
    reconciliation_exceptions_df: pd.DataFrame


# ============================================================
# DATE DIMENSION
# ============================================================

def _build_dim_date(dates: list) -> pd.DataFrame:

    valid_dates = [
        pd.Timestamp(d).normalize()
        for d in dates
        if pd.notna(d)
    ]

    if not valid_dates:
        return pd.DataFrame(
            columns=[
                "date_key",
                "full_date",
                "year_num",
                "quarter_num",
                "month_num",
                "month_name",
                "year_month",
                "week_of_year",
                "day_of_week",
                "day_name",
                "is_weekend",
            ]
        )

    start_date = min(valid_dates)
    end_date = max(valid_dates)

    full_range = pd.date_range(
        start=start_date,
        end=end_date,
        freq="D",
    )

    df = pd.DataFrame({"full_ts": full_range})

    df["date_key"] = (
        df["full_ts"].dt.strftime("%Y%m%d").astype("int64")
    )

    df["full_date"] = df["full_ts"].dt.date
    df["year_num"] = df["full_ts"].dt.year
    df["quarter_num"] = df["full_ts"].dt.quarter
    df["month_num"] = df["full_ts"].dt.month
    df["month_name"] = df["full_ts"].dt.strftime("%B")
    df["year_month"] = df["full_ts"].dt.strftime("%Y-%m")

    df["week_of_year"] = (
        df["full_ts"].dt.isocalendar().week.astype(int)
    )

    df["day_of_week"] = (
        df["full_ts"].dt.dayofweek + 1
    )

    df["day_name"] = df["full_ts"].dt.strftime("%A")

    df["is_weekend"] = (
        df["full_ts"].dt.dayofweek.isin([5, 6]).astype(int)
    )

    return df[
        [
            "date_key",
            "full_date",
            "year_num",
            "quarter_num",
            "month_num",
            "month_name",
            "year_month",
            "week_of_year",
            "day_of_week",
            "day_name",
            "is_weekend",
        ]
    ].drop_duplicates("date_key").reset_index(drop=True)


# ============================================================
# ORDER-LEVEL AGGREGATIONS
# ============================================================

def _aggregate_items(items_df: pd.DataFrame) -> pd.DataFrame:

    if items_df.empty:
        return pd.DataFrame(
            columns=[
                "order_id",
                "item_count",
                "unique_products",
                "unique_sellers",
                "total_item_price",
                "total_freight",
                "total_order_items_value",
            ]
        )

    result = items_df.groupby(
        "order_id",
        as_index=False,
    ).agg(
        item_count=("order_item_id", "count"),
        unique_products=("product_id", "nunique"),
        unique_sellers=("seller_id", "nunique"),
        total_item_price=("price", "sum"),
        total_freight=("freight_value", "sum"),
        total_order_items_value=("item_total", "sum"),
    )

    money_columns = [
        "total_item_price",
        "total_freight",
        "total_order_items_value",
    ]

    result[money_columns] = (
        result[money_columns].round(2)
    )

    return result


def _aggregate_payments(
    payments_df: pd.DataFrame,
) -> pd.DataFrame:

    if payments_df.empty:
        return pd.DataFrame(
            columns=[
                "order_id",
                "payment_record_count",
                "payment_method_count",
                "total_payment_value",
                "payment_methods",
                "total_installments",
            ]
        )

    result = payments_df.groupby(
        "order_id",
        as_index=False,
    ).agg(
        payment_record_count=("payment_sequential", "count"),
        payment_method_count=("payment_type", "nunique"),
        total_payment_value=("payment_value", "sum"),
        payment_methods=(
            "payment_type",
            lambda values: ", ".join(
                sorted(set(values.astype(str)))
            ),
        ),
        total_installments=(
            "payment_installments",
            "sum",
        ),
    )

    result["total_payment_value"] = (
        result["total_payment_value"].round(2)
    )

    return result


# ============================================================
# ORDER FINANCIAL SUMMARY
# ============================================================

def _build_order_summary(
    orders_df: pd.DataFrame,
    items_df: pd.DataFrame,
    payments_df: pd.DataFrame,
) -> pd.DataFrame:

    item_summary = _aggregate_items(items_df)

    payment_summary = _aggregate_payments(payments_df)

    result = orders_df.merge(
        item_summary,
        on="order_id",
        how="left",
        validate="one_to_one",
    )

    result = result.merge(
        payment_summary,
        on="order_id",
        how="left",
        validate="one_to_one",
    )

    numeric_columns = [
        "item_count",
        "unique_products",
        "unique_sellers",
        "total_item_price",
        "total_freight",
        "total_order_items_value",
        "payment_record_count",
        "payment_method_count",
        "total_payment_value",
        "total_installments",
    ]

    for column in numeric_columns:
        result[column] = pd.to_numeric(
            result[column],
            errors="coerce",
        )

    # Missing item/payment records remain identifiable.
    result["has_item_records"] = (
        result["item_count"].notna()
    )

    result["has_payment_records"] = (
        result["payment_record_count"].notna()
    )

    # Eligibility is metric-specific: missing item records do not erase
    # order-level facts, and payment eligibility is finalized by reconciliation.
    result["is_item_analytics_eligible"] = result["has_item_records"].astype(bool)
    result["item_analytics_status"] = result["is_item_analytics_eligible"].map(
        {True: "ELIGIBLE", False: "EXCLUDED_MISSING_ITEM_RECORDS"}
    )
    result["is_item_analytics_excluded"] = ~result["is_item_analytics_eligible"]
    result["is_payment_record_eligible"] = result["has_payment_records"].astype(bool)
    result["payment_record_status"] = result["is_payment_record_eligible"].map(
        {True: "PAYMENT_RECORD_PRESENT", False: "EXCLUDED_MISSING_PAYMENT_RECORD"}
    )

    # Zero is used for aggregation convenience.
    # The corresponding presence flags must be retained.
    result[numeric_columns] = (
        result[numeric_columns].fillna(0)
    )

    result["item_payment_difference"] = (
        result["total_payment_value"]
        - result["total_order_items_value"]
    ).round(2)

    # Explicit metric-ready values. These do not replace the source totals.
    result["item_analytics_order_value"] = result[
        "total_order_items_value"
    ].where(result["is_item_analytics_eligible"], 0).round(2)
    result["item_analytics_price"] = result["total_item_price"].where(
        result["is_item_analytics_eligible"], 0
    ).round(2)
    result["item_analytics_freight"] = result["total_freight"].where(
        result["is_item_analytics_eligible"], 0
    ).round(2)
    result["item_analytics_item_count"] = result["item_count"].where(
        result["is_item_analytics_eligible"], 0
    ).astype("int64")

    result["reconciliation_status"] = "MATCHED"

    result.loc[
        ~result["has_item_records"],
        "reconciliation_status",
    ] = "MISSING_ITEMS"

    result.loc[
        ~result["has_payment_records"],
        "reconciliation_status",
    ] = "MISSING_PAYMENTS"

    result.loc[
        (
            ~result["has_item_records"]
            & ~result["has_payment_records"]
        ),
        "reconciliation_status",
    ] = "MISSING_ITEMS_AND_PAYMENTS"

    matched_candidates = (
        result["has_item_records"]
        & result["has_payment_records"]
    )

    result.loc[
        matched_candidates
        & (result["item_payment_difference"].abs() > 0.01),
        "reconciliation_status",
    ] = "VALUE_MISMATCH"

    result["item_payment_match"] = (
        result["reconciliation_status"] == "MATCHED"
    )

    result["order_purchase_date"] = (
        pd.to_datetime(
            result["order_purchase_timestamp"],
            errors="coerce",
        ).dt.date
    )

    result["order_purchase_date_key"] = (
        pd.to_datetime(
            result["order_purchase_timestamp"],
            errors="coerce",
        ).dt.strftime("%Y%m%d")
    )

    result["order_purchase_date_key"] = pd.to_numeric(
        result["order_purchase_date_key"],
        errors="coerce",
    ).astype("Int64")

    result["order_approved_date"] = (
        pd.to_datetime(
            result["order_approved_at"],
            errors="coerce",
        ).dt.date
    )

    result["delivered_customer_date"] = (
        pd.to_datetime(
            result["order_delivered_customer_date"],
            errors="coerce",
        ).dt.date
    )

    result["estimated_delivery_date"] = (
        pd.to_datetime(
            result["order_estimated_delivery_date"],
            errors="coerce",
        ).dt.date
    )

    # The denominator is all orders; eligibility is defined per metric.
    result["item_analytics_eligible_order_count"] = result[
        "is_item_analytics_eligible"
    ].astype("int64")
    result["item_analytics_excluded_order_count"] = (
        ~result["is_item_analytics_eligible"]
    ).astype("int64")
    result["payment_record_eligible_order_count"] = result[
        "is_payment_record_eligible"
    ].astype("int64")
    result["payment_record_excluded_order_count"] = (
        ~result["is_payment_record_eligible"]
    ).astype("int64")

    return result


# ============================================================
# CUSTOMER DIMENSION
# ============================================================

def _build_dim_customer(
    orders_df: pd.DataFrame,
    order_summary_df: pd.DataFrame,
) -> pd.DataFrame:

    if orders_df.empty:
        return pd.DataFrame()

    customer_orders = order_summary_df.groupby(
        "customer_id",
        as_index=False,
    ).agg(
        total_orders=("order_id", "nunique"),
        total_order_item_value=(
            "item_analytics_order_value",
            "sum",
        ),
        total_payment_value=(
            "total_payment_value",
            "sum",
        ),
        item_eligible_orders=("is_item_analytics_eligible", "sum"),
        item_excluded_orders=("is_item_analytics_excluded", "sum"),
        first_order_date=(
            "order_purchase_date",
            "min",
        ),
        last_order_date=(
            "order_purchase_date",
            "max",
        ),
    )

    return customer_orders


# ============================================================
# RECONCILIATION EXCEPTIONS
# ============================================================

def _build_reconciliation_exceptions(
    order_summary_df: pd.DataFrame,
) -> pd.DataFrame:

    if order_summary_df.empty:
        return pd.DataFrame()

    exceptions = order_summary_df.loc[
        order_summary_df["reconciliation_status"] != "MATCHED"
    ].copy()

    keep_columns = [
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

    return exceptions[keep_columns].reset_index(drop=True)


# ============================================================
# MAIN ENRICHMENT FUNCTION
# ============================================================

def run_enrich_finance(
    ingest_result: IngestResult,
) -> EnrichFinanceResult:

    orders_df = ingest_result.orders_df.copy()
    payments_df = ingest_result.payments_df.copy()
    items_df = ingest_result.items_df.copy()

    if orders_df.empty:
        raise ValueError(
            "No valid Olist orders available for enrichment."
        )

    # Build order-level financial summary.
    order_summary_df = _build_order_summary(
        orders_df=orders_df,
        items_df=items_df,
        payments_df=payments_df,
    )

    # Customer-level aggregation.
    dim_customer_df = _build_dim_customer(
        orders_df,
        order_summary_df,
    )

    # Date dimension uses actual order dates.
    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    all_dates = []

    for column in date_columns:
        if column in orders_df.columns:
            all_dates.extend(
                pd.to_datetime(
                    orders_df[column],
                    errors="coerce",
                ).dropna().tolist()
            )

    dim_date_df = _build_dim_date(all_dates)

    # Identify payment/item reconciliation exceptions.
    reconciliation_exceptions_df = (
        _build_reconciliation_exceptions(
            order_summary_df
        )
    )

    return EnrichFinanceResult(
        dim_customer_df=dim_customer_df,
        dim_date_df=dim_date_df,
        fact_order_summary_df=order_summary_df,
        fact_order_payments_df=payments_df,
        fact_order_items_df=items_df,
        reconciliation_exceptions_df=(
            reconciliation_exceptions_df
        ),
    )


# ============================================================
# SCRIPT EXECUTION
# ============================================================

if __name__ == "__main__":

    ingest_result = run_ingest()

    result = run_enrich_finance(ingest_result)

    print("\n========== OLIST FINANCIAL ENRICHMENT ==========")

    print(
        f"Customer dimension: "
        f"{len(result.dim_customer_df):,} rows"
    )

    print(
        f"Date dimension: "
        f"{len(result.dim_date_df):,} rows"
    )

    print(
        f"Order summary: "
        f"{len(result.fact_order_summary_df):,} rows"
    )

    print(
        f"Payment records: "
        f"{len(result.fact_order_payments_df):,} rows"
    )

    print(
        f"Order-item records: "
        f"{len(result.fact_order_items_df):,} rows"
    )

    print(
        f"Reconciliation exceptions: "
        f"{len(result.reconciliation_exceptions_df):,} rows"
    )

    print("\nReconciliation status:")

    if not result.fact_order_summary_df.empty:
        print(
            result.fact_order_summary_df[
                "reconciliation_status"
            ].value_counts().to_string()
        )

    print("================================================")
