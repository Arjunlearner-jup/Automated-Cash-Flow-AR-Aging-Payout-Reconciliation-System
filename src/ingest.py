
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

import pandas as pd

import config


# ============================================================
# RESULT STRUCTURE
# ============================================================

@dataclass
class IngestResult:
    # Retained from the original project.
    # This represents the cleaned order-item dataframe.
    clean_lines_df: pd.DataFrame

    quarantine_df: pd.DataFrame

    raw_rows_read: int
    clean_rows_count: int
    quarantined_rows_count: int

    # Separate Olist datasets.
    orders_df: pd.DataFrame
    payments_df: pd.DataFrame
    items_df: pd.DataFrame

    # Individual source counts.
    orders_raw_count: int
    payments_raw_count: int
    items_raw_count: int

    orders_clean_count: int
    payments_clean_count: int
    items_clean_count: int


# ============================================================
# SOURCE FILES AND SCHEMAS
# ============================================================

DEFAULT_FILES = {
    "orders": "olist_orders_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "items": "olist_order_items_dataset.csv",
}

REQUIRED_COLUMNS = {
    "orders": [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
    ],
    "payments": [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ],
    "items": [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ],
}

QUARANTINE_COLUMNS = [
    "source_file",
    "source_dataset",
    "source_row_num",
    "quarantine_stage",
    "quarantine_reason",
    "raw_record",
]


# ============================================================
# GENERAL HELPERS
# ============================================================

def _get_input_paths(
    input_files: Mapping[str, Path] | None = None,
) -> dict[str, Path]:

    if input_files is not None:
        paths = {
            name: Path(path)
            for name, path in input_files.items()
        }

        missing = set(DEFAULT_FILES) - set(paths)

        if missing:
            raise ValueError(
                f"Missing input file definitions: {sorted(missing)}"
            )

        return {name: paths[name] for name in DEFAULT_FILES}

    data_dir = Path(
        getattr(
            config,
            "DATA_DIR",
            Path(__file__).resolve().parent / "data",
        )
    )

    return {
        name: data_dir / filename
        for name, filename in DEFAULT_FILES.items()
    }


def _read_csv(file_path: Path, dataset: str) -> pd.DataFrame:

    if not file_path.exists():
        raise FileNotFoundError(
            f"{dataset} input file not found: {file_path}"
        )

    df = pd.read_csv(
        file_path,
        dtype=str,
        keep_default_na=False,
        encoding="utf-8-sig",
        encoding_errors="replace",
    )

    df.columns = [
        str(col).strip().lower()
        for col in df.columns
    ]

    if df.columns.duplicated().any():
        duplicates = df.columns[df.columns.duplicated()].tolist()

        raise ValueError(
            f"Duplicate column names in {file_path.name}: {duplicates}"
        )

    missing_columns = (
        set(REQUIRED_COLUMNS[dataset]) - set(df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Invalid {dataset} schema in {file_path.name}. "
            f"Missing columns: {sorted(missing_columns)}"
        )

    df["source_file"] = file_path.name
    df["source_dataset"] = dataset

    # CSV header is row 1; first data record is row 2.
    df["source_row_num"] = range(2, len(df) + 2)

    return df


def _clean_text(series: pd.Series) -> pd.Series:
    return series.astype(str).str.strip()


def _to_numeric(series: pd.Series) -> pd.Series:
    return pd.to_numeric(
        _clean_text(series).replace("", pd.NA),
        errors="coerce",
    )


def _to_datetime(series: pd.Series) -> pd.Series:
    return pd.to_datetime(
        _clean_text(series).replace("", pd.NA),
        errors="coerce",
    )


def _is_invalid_nonblank_date(
    raw: pd.Series,
    parsed: pd.Series,
) -> pd.Series:

    return (
        _clean_text(raw).ne("")
        & parsed.isna()
    )


def _make_quarantine(
    df: pd.DataFrame,
    reasons: pd.Series,
    stage: str,
) -> pd.DataFrame:

    mask = reasons.ne("")

    if not mask.any():
        return pd.DataFrame(columns=QUARANTINE_COLUMNS)

    result = df.loc[
        mask,
        [
            "source_file",
            "source_dataset",
            "source_row_num",
        ],
    ].copy()

    result["quarantine_stage"] = stage
    result["quarantine_reason"] = reasons.loc[mask]

    raw_columns = [
        col for col in df.columns
        if col not in {
            "source_file",
            "source_dataset",
            "source_row_num",
        }
    ]

    result["raw_record"] = df.loc[mask, raw_columns].apply(
        lambda row: json.dumps(
            row.to_dict(),
            default=str,
            ensure_ascii=False,
        ),
        axis=1,
    )

    return result[QUARANTINE_COLUMNS]


def _combine_reasons(
    reason_columns: list[pd.Series],
) -> pd.Series:

    if not reason_columns:
        return pd.Series(dtype=str)

    result = pd.Series(
        "",
        index=reason_columns[0].index,
        dtype="object",
    )

    for reason in reason_columns:
        reason = reason.fillna("")

        result = result.where(
            reason.eq(""),
            result + "; " + reason,
        )

        result = reason.where(
            result.eq(""),
            result,
        )

    return result


def _duplicate_reason(
    df: pd.DataFrame,
    key_columns: list[str],
    label: str,
) -> pd.Series:

    duplicate_mask = df.duplicated(
        subset=key_columns,
        keep="first",
    )

    return pd.Series(
        [
            f"DUPLICATE_{label}"
            if duplicate else ""
            for duplicate in duplicate_mask
        ],
        index=df.index,
    )


# ============================================================
# ORDERS INGESTION
# ============================================================

def _process_orders(
    raw: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:

    df = raw.copy()

    order_id = _clean_text(df["order_id"])
    customer_id = _clean_text(df["customer_id"])
    status = _clean_text(df["order_status"]).str.lower()

    purchase_ts = _to_datetime(
        df["order_purchase_timestamp"]
    )

    reasons = [
        order_id.eq("").map(
            lambda x: "MISSING_ORDER_ID" if x else ""
        ),
        customer_id.eq("").map(
            lambda x: "MISSING_CUSTOMER_ID" if x else ""
        ),
        status.eq("").map(
            lambda x: "MISSING_ORDER_STATUS" if x else ""
        ),
        purchase_ts.isna().map(
            lambda x: "INVALID_PURCHASE_TIMESTAMP" if x else ""
        ),
        _duplicate_reason(
            df,
            ["order_id"],
            "ORDER_ID",
        ),
    ]

    # Optional order timestamps.
    optional_dates = [
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    parsed_dates = {}

    for column in optional_dates:
        parsed = _to_datetime(df[column])
        parsed_dates[column] = parsed

        reasons.append(
            _is_invalid_nonblank_date(
                df[column],
                parsed,
            ).map(
                lambda x, col=column:
                f"INVALID_{col.upper()}" if x else ""
            )
        )

    reason_series = _combine_reasons(reasons)

    quarantine = _make_quarantine(
        df,
        reason_series,
        "ORDERS",
    )

    clean = df.loc[reason_series.eq("")].copy()

    clean["order_id"] = order_id.loc[clean.index]
    clean["customer_id"] = customer_id.loc[clean.index]
    clean["order_status"] = status.loc[clean.index]
    clean["order_purchase_timestamp"] = purchase_ts.loc[
        clean.index
    ]

    for column, parsed in parsed_dates.items():
        clean[column] = parsed.loc[clean.index]

    keep_columns = [
        "source_file",
        "source_row_num",
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        *optional_dates,
    ]

    return (
        clean[keep_columns].reset_index(drop=True),
        quarantine,
    )


# ============================================================
# PAYMENTS INGESTION
# ============================================================

def _process_payments(
    raw: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:

    df = raw.copy()

    order_id = _clean_text(df["order_id"])
    payment_type = _clean_text(
        df["payment_type"]
    ).str.lower()

    sequential = _to_numeric(
        df["payment_sequential"]
    )

    installments = _to_numeric(
        df["payment_installments"]
    )

    payment_value = _to_numeric(
        df["payment_value"]
    )

    reasons = [
        order_id.eq("").map(
            lambda x: "MISSING_ORDER_ID" if x else ""
        ),
        payment_type.eq("").map(
            lambda x: "MISSING_PAYMENT_TYPE" if x else ""
        ),
        (
            sequential.isna()
            | sequential.lt(1)
            | sequential.mod(1).ne(0)
        ).map(
            lambda x:
            "INVALID_PAYMENT_SEQUENTIAL" if x else ""
        ),
        (
            installments.isna()
            | installments.lt(0)
            | installments.mod(1).ne(0)
        ).map(
            lambda x:
            "INVALID_PAYMENT_INSTALLMENTS" if x else ""
        ),
        (
            payment_value.isna()
            | payment_value.lt(0)
        ).map(
            lambda x:
            "INVALID_PAYMENT_VALUE" if x else ""
        ),
        _duplicate_reason(
            df,
            ["order_id", "payment_sequential"],
            "PAYMENT_KEY",
        ),
    ]

    reason_series = _combine_reasons(reasons)

    quarantine = _make_quarantine(
        df,
        reason_series,
        "PAYMENTS",
    )

    clean = df.loc[reason_series.eq("")].copy()

    clean["order_id"] = order_id.loc[clean.index]
    clean["payment_sequential"] = sequential.loc[
        clean.index
    ].astype("int64")

    clean["payment_type"] = payment_type.loc[clean.index]

    clean["payment_installments"] = installments.loc[
        clean.index
    ].astype("int64")

    clean["payment_value"] = payment_value.loc[
        clean.index
    ].round(2)

    keep_columns = [
        "source_file",
        "source_row_num",
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ]

    return (
        clean[keep_columns].reset_index(drop=True),
        quarantine,
    )


# ============================================================
# ORDER ITEMS INGESTION
# ============================================================

def _process_items(
    raw: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:

    df = raw.copy()

    order_id = _clean_text(df["order_id"])
    product_id = _clean_text(df["product_id"])
    seller_id = _clean_text(df["seller_id"])

    item_id = _to_numeric(df["order_item_id"])
    price = _to_numeric(df["price"])
    freight = _to_numeric(df["freight_value"])

    shipping_date = _to_datetime(
        df["shipping_limit_date"]
    )

    reasons = [
        order_id.eq("").map(
            lambda x: "MISSING_ORDER_ID" if x else ""
        ),
        product_id.eq("").map(
            lambda x: "MISSING_PRODUCT_ID" if x else ""
        ),
        seller_id.eq("").map(
            lambda x: "MISSING_SELLER_ID" if x else ""
        ),
        (
            item_id.isna()
            | item_id.lt(1)
            | item_id.mod(1).ne(0)
        ).map(
            lambda x: "INVALID_ORDER_ITEM_ID" if x else ""
        ),
        (
            price.isna()
            | price.lt(0)
        ).map(
            lambda x: "INVALID_ITEM_PRICE" if x else ""
        ),
        (
            freight.isna()
            | freight.lt(0)
        ).map(
            lambda x: "INVALID_FREIGHT_VALUE" if x else ""
        ),
        _is_invalid_nonblank_date(
            df["shipping_limit_date"],
            shipping_date,
        ).map(
            lambda x:
            "INVALID_SHIPPING_LIMIT_DATE" if x else ""
        ),
        _duplicate_reason(
            df,
            ["order_id", "order_item_id"],
            "ORDER_ITEM_KEY",
        ),
    ]

    reason_series = _combine_reasons(reasons)

    quarantine = _make_quarantine(
        df,
        reason_series,
        "ORDER_ITEMS",
    )

    clean = df.loc[reason_series.eq("")].copy()

    clean["order_id"] = order_id.loc[clean.index]
    clean["order_item_id"] = item_id.loc[
        clean.index
    ].astype("int64")

    clean["product_id"] = product_id.loc[clean.index]
    clean["seller_id"] = seller_id.loc[clean.index]

    clean["price"] = price.loc[clean.index].round(2)
    clean["freight_value"] = freight.loc[
        clean.index
    ].round(2)

    clean["shipping_limit_date"] = shipping_date.loc[
        clean.index
    ]

    clean["item_total"] = (
        clean["price"] + clean["freight_value"]
    ).round(2)

    keep_columns = [
        "source_file",
        "source_row_num",
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
        "item_total",
    ]

    return (
        clean[keep_columns].reset_index(drop=True),
        quarantine,
    )


# ============================================================
# REFERENTIAL INTEGRITY
# ============================================================

def _quarantine_orphan_records(
    df: pd.DataFrame,
    valid_order_ids: set[str],
    dataset: str,
) -> tuple[pd.DataFrame, pd.DataFrame]:

    orphan_mask = ~df["order_id"].isin(valid_order_ids)

    if not orphan_mask.any():
        return (
            df.reset_index(drop=True),
            pd.DataFrame(columns=QUARANTINE_COLUMNS),
        )

    orphan = df.loc[orphan_mask].copy()

    quarantine = _make_quarantine(
        orphan,
        pd.Series(
            "ORPHAN_ORDER_REFERENCE",
            index=orphan.index,
        ),
        "REFERENTIAL_INTEGRITY",
    )

    clean = df.loc[~orphan_mask].copy()

    return (
        clean.reset_index(drop=True),
        quarantine,
    )


# ============================================================
# MAIN INGESTION FUNCTION
# ============================================================

def run_ingest(
    input_files: Mapping[str, Path] | None = None,
) -> IngestResult:

    config.ensure_directories()

    paths = _get_input_paths(input_files)

    # Read each source independently.
    raw_orders = _read_csv(paths["orders"], "orders")
    raw_payments = _read_csv(paths["payments"], "payments")
    raw_items = _read_csv(paths["items"], "items")

    # Process and validate each dataset.
    orders_df, orders_q = _process_orders(raw_orders)

    payments_df, payments_q = _process_payments(
        raw_payments
    )

    items_df, items_q = _process_items(raw_items)

    # Validate relationships against valid order records.
    valid_order_ids = set(orders_df["order_id"])

    payments_df, payments_orphans_q = (
        _quarantine_orphan_records(
            payments_df,
            valid_order_ids,
            "payments",
        )
    )

    items_df, items_orphans_q = (
        _quarantine_orphan_records(
            items_df,
            valid_order_ids,
            "items",
        )
    )

    # Combine all quarantine records.
    quarantine_frames = [
        orders_q,
        payments_q,
        items_q,
        payments_orphans_q,
        items_orphans_q,
    ]

    quarantine_df = pd.concat(
        quarantine_frames,
        ignore_index=True,
    )

    quarantine_path = Path(config.QUARANTINE_CSV_PATH)
    quarantine_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    quarantine_df.to_csv(
        quarantine_path,
        index=False,
    )

    # Backward-compatible field:
    # clean_lines_df represents cleaned Olist order items.
    clean_lines_df = items_df.copy()

    raw_rows_read = (
        len(raw_orders)
        + len(raw_payments)
        + len(raw_items)
    )

    clean_rows_count = (
        len(orders_df)
        + len(payments_df)
        + len(items_df)
    )

    return IngestResult(
        clean_lines_df=clean_lines_df,
        quarantine_df=quarantine_df.reset_index(drop=True),

        raw_rows_read=raw_rows_read,
        clean_rows_count=clean_rows_count,
        quarantined_rows_count=len(quarantine_df),

        orders_df=orders_df,
        payments_df=payments_df,
        items_df=items_df,

        orders_raw_count=len(raw_orders),
        payments_raw_count=len(raw_payments),
        items_raw_count=len(raw_items),

        orders_clean_count=len(orders_df),
        payments_clean_count=len(payments_df),
        items_clean_count=len(items_df),
    )


# ============================================================
# SCRIPT EXECUTION
# ============================================================

if __name__ == "__main__":

    result = run_ingest()

    print("\n========== OLIST INGESTION SUMMARY ==========")

    print(
        f"Orders:   raw={result.orders_raw_count:,} | "
        f"clean={result.orders_clean_count:,}"
    )

    print(
        f"Payments: raw={result.payments_raw_count:,} | "
        f"clean={result.payments_clean_count:,}"
    )

    print(
        f"Items:    raw={result.items_raw_count:,} | "
        f"clean={result.items_clean_count:,}"
    )

    print("---------------------------------------------")

    print(f"Total raw records:        {result.raw_rows_read:,}")
    print(f"Total clean records:      {result.clean_rows_count:,}")
    print(f"Total quarantined rows:   {result.quarantined_rows_count:,}")

    print("---------------------------------------------")

    print(
        "Quarantine log: "
        f"{config.QUARANTINE_CSV_PATH}"
    )

    print("=============================================")
