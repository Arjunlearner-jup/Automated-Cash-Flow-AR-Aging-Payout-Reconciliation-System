from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fpdf import FPDF
import pandas as pd
from sqlalchemy import text

import config
from src.enrich_finance import EnrichFinanceResult, run_enrich_finance
from src.ingest import IngestResult, run_ingest
from src.load_mysql import get_mysql_engine
from src.reconcile_payouts import ReconcilePayoutsResult, run_reconcile_payouts


@dataclass
class ReportResult:
    pdf_path: Path
    total_billed: float
    total_collected: float
    total_open_ar: float
    payout_match_rate_pct: float
    exception_batches_count: int
    quarantined_rows_count: int


def _safe_text(val: Any) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    text_val = str(val)
    # Replace common Unicode punctuation with Latin-1 safe equivalents for built-in PDF fonts
    replacements = {
        "\u2014": "-",
        "\u2013": "-",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u20ac": "EUR ",
        "\u00a3": "GBP ",
    }
    for src_ch, dst_ch in replacements.items():
        text_val = text_val.replace(src_ch, dst_ch)
    return text_val.encode("latin-1", errors="replace").decode("latin-1")


def _load_metrics_from_mysql() -> dict[str, Any] | None:
    try:
        engine = get_mysql_engine(create_db_if_missing=False)
        with engine.connect() as conn:
            ar_summary = pd.read_sql(
                text(
                    """
                    SELECT
                        COALESCE(SUM(CASE WHEN invoice_status <> 'CANCELLED' THEN net_invoice_amount ELSE 0 END), 0) AS total_billed,
                        COALESCE(SUM(amount_paid), 0) AS total_collected,
                        COALESCE(SUM(open_balance), 0) AS total_open_ar,
                        COALESCE(AVG(dso_days), 0) AS avg_dso_days,
                        COUNT(*) AS total_invoices,
                        SUM(CASE WHEN invoice_status = 'OVERDUE' THEN 1 ELSE 0 END) AS overdue_invoices
                    FROM fact_ar_invoices
                    """
                ),
                conn,
            )

            aging_df = pd.read_sql(
                text(
                    """
                    SELECT
                        aging_bucket,
                        COUNT(*) AS invoice_count,
                        COALESCE(SUM(open_balance), 0) AS open_ar,
                        ROUND(COALESCE(AVG(dso_days), 0), 1) AS avg_dso
                    FROM fact_ar_invoices
                    WHERE invoice_status <> 'CANCELLED'
                    GROUP BY aging_bucket
                    ORDER BY FIELD(aging_bucket, 'Current', '1-30 Days', '31-60 Days', '61-90 Days', '90+ Days', 'Settled')
                    """
                ),
                conn,
            )

            cf_df = pd.read_sql(
                text(
                    """
                    SELECT
                        `year_month`,
                        week_of_year,
                        MIN(week_start_date) AS week_start_date,
                        COALESCE(SUM(total_expected_inflow), 0) AS expected_inflow,
                        COALESCE(SUM(total_actual_inflow), 0) AS actual_inflow,
                        COALESCE(SUM(total_cash_variance), 0) AS cash_variance
                    FROM vw_weekly_cashflow_summary
                    GROUP BY `year_month`, week_of_year
                    ORDER BY `year_month` DESC, week_of_year DESC
                    LIMIT 8
                    """
                ),
                conn,
            )

            payout_summary = pd.read_sql(
                text(
                    """
                    SELECT
                        COUNT(*) AS total_batches,
                        SUM(CASE WHEN recon_status = 'MATCHED' THEN 1 ELSE 0 END) AS matched_batches,
                        COALESCE(SUM(gross_settled_amount), 0) AS gross_settled,
                        COALESCE(SUM(expected_net_payout), 0) AS expected_net,
                        COALESCE(SUM(bank_settled_payout), 0) AS bank_settled,
                        COALESCE(SUM(payout_variance), 0) AS total_variance
                    FROM fact_payout_reconciliation
                    """
                ),
                conn,
            )

            exc_df = pd.read_sql(
                text(
                    """
                    SELECT
                        payout_batch_id,
                        payout_settlement_date,
                        recon_status,
                        expected_net_payout,
                        bank_settled_payout,
                        payout_variance
                    FROM vw_reconciliation_exceptions
                    ORDER BY ABS(payout_variance) DESC
                    LIMIT 8
                    """
                ),
                conn,
            )

            q_cnt = conn.execute(text("SELECT COUNT(*) FROM quarantine_rows")).scalar() or 0

        engine.dispose()
        return {
            "ar_summary": ar_summary,
            "aging_df": aging_df,
            "cf_df": cf_df,
            "payout_summary": payout_summary,
            "exc_df": exc_df,
            "quarantined_rows_count": int(q_cnt),
        }
    except Exception:
        return None


def _build_metrics_from_frames(
    ingest_result: IngestResult,
    enrich_result: EnrichFinanceResult,
    reconcile_result: ReconcilePayoutsResult,
) -> dict[str, Any]:
    ar_df = reconcile_result.fact_ar_invoices_df.copy()
    cf_df = enrich_result.fact_cashflow_forecast_df.copy()
    po_df = reconcile_result.fact_payout_reconciliation_df.copy()

    non_cancel = ar_df[ar_df["invoice_status"] != "CANCELLED"] if not ar_df.empty else pd.DataFrame()
    ar_summary = pd.DataFrame(
        [
            {
                "total_billed": float(non_cancel["net_invoice_amount"].sum()) if not non_cancel.empty else 0.0,
                "total_collected": float(ar_df["amount_paid"].sum()) if not ar_df.empty else 0.0,
                "total_open_ar": float(ar_df["open_balance"].sum()) if not ar_df.empty else 0.0,
                "avg_dso_days": float(ar_df["dso_days"].dropna().mean()) if not ar_df.empty and not ar_df["dso_days"].dropna().empty else 0.0,
                "total_invoices": int(len(ar_df)),
                "overdue_invoices": int((ar_df["invoice_status"] == "OVERDUE").sum()) if not ar_df.empty else 0,
            }
        ]
    )

    if not non_cancel.empty:
        aging_df = (
            non_cancel.groupby("aging_bucket", as_index=False)
            .agg(
                invoice_count=("invoice_id", "count"),
                open_ar=("open_balance", "sum"),
                avg_dso=("dso_days", lambda s: round(float(s.dropna().mean()), 1) if not s.dropna().empty else 0.0),
            )
        )
    else:
        aging_df = pd.DataFrame(columns=["aging_bucket", "invoice_count", "open_ar", "avg_dso"])

    if not cf_df.empty:
        cf_tmp = cf_df.copy()
        cf_tmp["exp_ts"] = pd.to_datetime(cf_tmp["expected_cash_date"])
        cf_tmp["year_month"] = cf_tmp["exp_ts"].dt.strftime("%Y-%m")
        cf_tmp["week_of_year"] = cf_tmp["exp_ts"].dt.isocalendar().week.astype(int)
        cf_tmp["week_start_date"] = (cf_tmp["exp_ts"] - pd.to_timedelta(cf_tmp["exp_ts"].dt.dayofweek, unit="D")).dt.date
        cf_agg = (
            cf_tmp.groupby(["year_month", "week_of_year"], as_index=False)
            .agg(
                week_start_date=("week_start_date", "min"),
                expected_inflow=("expected_inflow", "sum"),
                actual_inflow=("actual_inflow", "sum"),
                cash_variance=("cash_variance_amount", "sum"),
            )
            .sort_values(["year_month", "week_of_year"], ascending=False)
            .head(8)
        )
    else:
        cf_agg = pd.DataFrame(columns=["year_month", "week_of_year", "week_start_date", "expected_inflow", "actual_inflow", "cash_variance"])

    if not po_df.empty:
        payout_summary = pd.DataFrame(
            [
                {
                    "total_batches": int(len(po_df)),
                    "matched_batches": int((po_df["recon_status"] == "MATCHED").sum()),
                    "gross_settled": float(po_df["gross_settled_amount"].sum()),
                    "expected_net": float(po_df["expected_net_payout"].sum()),
                    "bank_settled": float(po_df["bank_settled_payout"].sum()),
                    "total_variance": float(po_df["payout_variance"].sum()),
                }
            ]
        )
        exc_df = (
            po_df[po_df["recon_status"] != "MATCHED"]
            .assign(abs_var=lambda d: d["payout_variance"].abs())
            .sort_values("abs_var", ascending=False)
            .head(8)[
                [
                    "payout_batch_id",
                    "payout_settlement_date",
                    "recon_status",
                    "expected_net_payout",
                    "bank_settled_payout",
                    "payout_variance",
                ]
            ]
        )
    else:
        payout_summary = pd.DataFrame(
            [{"total_batches": 0, "matched_batches": 0, "gross_settled": 0.0, "expected_net": 0.0, "bank_settled": 0.0, "total_variance": 0.0}]
        )
        exc_df = pd.DataFrame(columns=["payout_batch_id", "payout_settlement_date", "recon_status", "expected_net_payout", "bank_settled_payout", "payout_variance"])

    q_total = len(ingest_result.quarantine_df) + (
        len(reconcile_result.extra_quarantine_df)
        if reconcile_result.extra_quarantine_df is not None and not reconcile_result.extra_quarantine_df.empty
        else 0
    )

    return {
        "ar_summary": ar_summary,
        "aging_df": aging_df,
        "cf_df": cf_agg,
        "payout_summary": payout_summary,
        "exc_df": exc_df,
        "quarantined_rows_count": q_total,
    }


class CashflowPDF(FPDF):
    def header(self) -> None:
        self.set_font("Helvetica", "B", 13)
        self.cell(0, 8, _safe_text("Cash-Flow, AR Aging & Payout Reconciliation Pack"), ln=1)
        self.set_font("Helvetica", "", 9)
        self.set_text_color(90, 90, 90)
        self.cell(0, 5, _safe_text(f"Snapshot Date: {config.SNAPSHOT_DATE} | Database: {config.MYSQL_DATABASE}"), ln=1)
        self.set_text_color(0, 0, 0)
        self.ln(2)

    def footer(self) -> None:
        self.set_y(-12)
        self.set_font("Helvetica", "I", 8)
        self.set_text_color(110, 110, 110)
        self.cell(0, 6, _safe_text(f"Page {self.page_no()}"), align="C")
        self.set_text_color(0, 0, 0)

    def section_title(self, title: str) -> None:
        self.set_font("Helvetica", "B", 11)
        self.set_fill_color(235, 240, 248)
        self.cell(0, 7, _safe_text(f"  {title}"), ln=1, fill=True)
        self.ln(2)


def run_report(
    ingest_result: IngestResult | None = None,
    enrich_result: EnrichFinanceResult | None = None,
    reconcile_result: ReconcilePayoutsResult | None = None,
    prefer_mysql: bool = True,
) -> ReportResult:
    config.ensure_directories()

    metrics = _load_metrics_from_mysql() if prefer_mysql else None
    if metrics is None:
        if ingest_result is None or enrich_result is None or reconcile_result is None:
            ingest_result = run_ingest()
            enrich_result = run_enrich_finance(ingest_result)
            reconcile_result = run_reconcile_payouts(enrich_result)
        metrics = _build_metrics_from_frames(ingest_result, enrich_result, reconcile_result)

    ar_row = metrics["ar_summary"].iloc[0]
    po_row = metrics["payout_summary"].iloc[0]
    aging_df: pd.DataFrame = metrics["aging_df"]
    cf_df: pd.DataFrame = metrics["cf_df"]
    exc_df: pd.DataFrame = metrics["exc_df"]
    q_count = int(metrics["quarantined_rows_count"])

    total_billed = float(ar_row["total_billed"])
    total_collected = float(ar_row["total_collected"])
    total_open_ar = float(ar_row["total_open_ar"])
    avg_dso = float(ar_row["avg_dso_days"])
    overdue_inv = int(ar_row["overdue_invoices"])

    total_batches = int(po_row["total_batches"])
    matched_batches = int(po_row["matched_batches"])
    exception_batches = max(0, total_batches - matched_batches)
    match_rate = round((matched_batches / total_batches) * 100, 1) if total_batches > 0 else 0.0
    total_payout_var = float(po_row["total_variance"])

    pdf = CashflowPDF(orientation="P", unit="mm", format="A4")
    pdf.set_auto_page_break(auto=True, margin=14)
    pdf.add_page()

    # Executive KPI Summary
    pdf.section_title("1. Executive Liquidity, AR & Reconciliation KPIs")
    pdf.set_font("Helvetica", "", 10)
    kpi_lines = [
        f"Total Net Billed (Excl. Cancelled): {total_billed:,.2f}   |   Collected Cash: {total_collected:,.2f}",
        f"Open AR Balance: {total_open_ar:,.2f}   |   Overdue Invoices: {overdue_inv:,}   |   Avg DSO: {avg_dso:.1f} days",
        f"Payout Batches: {total_batches:,} ({match_rate:.1f}% Matched, {exception_batches:,} Exceptions)   |   Net Variance: {total_payout_var:+,.2f}",
        f"Quarantined Rows Audited: {q_count:,}",
    ]
    for line in kpi_lines:
        pdf.cell(0, 6, _safe_text(line), ln=1)
    pdf.ln(3)

    # AR Aging Buckets
    pdf.section_title("2. AR Aging Buckets (As of Snapshot Date)")
    pdf.set_font("Helvetica", "B", 9)
    col_w_ar = [45, 30, 55, 35, 25]
    headers_ar = ["Aging Bucket", "Invoices", "Open AR", "Avg DSO (d)", "% Open AR"]
    for w, h in zip(col_w_ar, headers_ar):
        pdf.cell(w, 6, _safe_text(h), border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 9)
    if aging_df.empty:
        pdf.cell(sum(col_w_ar), 6, _safe_text("No AR aging rows available."), border=1, ln=1)
    else:
        for _, r in aging_df.iterrows():
            open_val = float(r["open_ar"])
            pct = (open_val / total_open_ar * 100.0) if total_open_ar > 0 else 0.0
            vals = [
                str(r["aging_bucket"]),
                f"{int(r['invoice_count']):,}",
                f"{open_val:,.2f}",
                f"{float(r['avg_dso']):.1f}",
                f"{pct:.1f}%",
            ]
            for w, v in zip(col_w_ar, vals):
                pdf.cell(w, 6, _safe_text(v), border=1)
            pdf.ln()
    pdf.ln(3)

    # Weekly Cash-Flow Forecast vs Actual
    pdf.section_title("3. Recent Weekly Cash-Flow (Expected vs. Actual)")
    pdf.set_font("Helvetica", "B", 9)
    col_w_cf = [35, 35, 40, 40, 40]
    headers_cf = ["Year-Month", "Week Start", "Expected Inflow", "Actual Inflow", "Cash Variance"]
    for w, h in zip(col_w_cf, headers_cf):
        pdf.cell(w, 6, _safe_text(h), border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 9)
    if cf_df.empty:
        pdf.cell(sum(col_w_cf), 6, _safe_text("No cash-flow rows available."), border=1, ln=1)
    else:
        for _, r in cf_df.iterrows():
            vals = [
                str(r["year_month"]),
                str(r["week_start_date"]),
                f"{float(r['expected_inflow']):,.2f}",
                f"{float(r['actual_inflow']):,.2f}",
                f"{float(r['cash_variance']):+,.2f}",
            ]
            for w, v in zip(col_w_cf, vals):
                pdf.cell(w, 6, _safe_text(v), border=1)
            pdf.ln()
    pdf.ln(3)

    # Payout Reconciliation Exceptions
    pdf.section_title("4. Top Payout Reconciliation Exceptions")
    pdf.set_font("Helvetica", "B", 9)
    col_w_po = [34, 28, 34, 32, 32, 30]
    headers_po = ["Batch ID", "Settle Date", "Status", "Expected Net", "Bank Net", "Variance"]
    for w, h in zip(col_w_po, headers_po):
        pdf.cell(w, 6, _safe_text(h), border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 9)
    if exc_df.empty:
        pdf.cell(sum(col_w_po), 6, _safe_text("No payout exceptions flagged."), border=1, ln=1)
    else:
        for _, r in exc_df.iterrows():
            vals = [
                str(r["payout_batch_id"]),
                str(r["payout_settlement_date"]),
                str(r["recon_status"]),
                f"{float(r['expected_net_payout']):,.2f}",
                f"{float(r['bank_settled_payout']):,.2f}",
                f"{float(r['payout_variance']):+,.2f}",
            ]
            for w, v in zip(col_w_po, vals):
                pdf.cell(w, 6, _safe_text(v), border=1)
            pdf.ln()

    out_path = config.PDF_REPORT_PATH
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pdf.output(str(out_path))

    return ReportResult(
        pdf_path=out_path,
        total_billed=round(total_billed, 2),
        total_collected=round(total_collected, 2),
        total_open_ar=round(total_open_ar, 2),
        payout_match_rate_pct=match_rate,
        exception_batches_count=exception_batches,
        quarantined_rows_count=q_count,
    )


if __name__ == "__main__":
    res = run_report()
    print(f"PDF generated: {res.pdf_path}")
    print(
        f"Billed={res.total_billed:,.2f} | Collected={res.total_collected:,.2f} | "
        f"Open AR={res.total_open_ar:,.2f} | Match Rate={res.payout_match_rate_pct:.1f}% | "
        f"Quarantined={res.quarantined_rows_count:,}"
    )