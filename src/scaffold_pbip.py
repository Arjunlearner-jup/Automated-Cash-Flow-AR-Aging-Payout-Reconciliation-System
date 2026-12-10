from __future__ import annotations


from dataclasses import dataclass

import json
import re
import shutil
import sys
import uuid
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import URL, Engine

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
import config

PROJECT_NAME = getattr(config, "PBIP_PROJECT_NAME", "olist_order_payment_engine")
PBIP_ROOT = Path(getattr(config, "PBIP_DIR", PROJECT_ROOT / "pbip"))
DATABASE = config.MYSQL_DATABASE
PAGES = [
    "Executive Order & Payment Overview",
    "Payment Reconciliation & Exceptions",
    "Data Quality & Pipeline Audit",
]
CORE_TABLES = [
    "raw_orders", "raw_payments", "raw_order_items",
    "dim_customer", "dim_date",
    "fact_order_summary", "fact_order_payments", "fact_order_items",
    "fact_order_payment_reconciliation", "reconciliation_exceptions",
    "quarantine_rows",
]
OPTIONAL_TABLES = ["pipeline_run_log"]
REQUIRED_COLUMNS = {
    "fact_order_summary": {
        "order_id", "order_status", "total_order_items_value", "total_payment_value"
    },
    "fact_order_payment_reconciliation": {
        "order_id", "expected_order_value", "actual_payment_value",
        "payment_item_variance", "recon_status"
    },
    "dim_date": {"date_key", "full_date"},
}


@dataclass
class ScaffoldPBIPResult:
    pbip_file: Path
    semantic_model_dir: Path
    report_dir: Path
    
    pages_created: list[str]
    tables_included: list[str]


def _guid() -> str:
    return str(uuid.uuid4())


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def _write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content.rstrip() + "\n", encoding="utf-8")


def _m_quote(value: object) -> str:
    return '"' + str(value).replace('"', '""') + '"'


def _identifier(value: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        return value
    return "'" + value.replace("'", "''") + "'"


def _dax_table(table: str) -> str:
    return "'" + table.replace("'", "''") + "'"


def _dax_col(table: str, column: str) -> str:
    return f"{_dax_table(table)}[{column}]"


def get_mysql_engine() -> Engine:
    url = URL.create(
        "mysql+pymysql",
        username=config.MYSQL_USER,
        password=config.MYSQL_PASSWORD,
        host=config.MYSQL_HOST,
        port=int(config.MYSQL_PORT),
        database=DATABASE,
        query={"charset": "utf8mb4"},
    )
    return create_engine(url, pool_pre_ping=True)


def discover_schema(engine: Engine) -> dict[str, list[dict[str, Any]]]:
    inspector = inspect(engine)
    available = set(inspector.get_table_names())
    missing = [table for table in CORE_TABLES if table not in available]
    if missing:
        raise RuntimeError(
            f"Missing tables in {DATABASE!r}: {', '.join(missing)}. "
            "Run main.py and confirm the configured MySQL database."
        )

    names = CORE_TABLES + [t for t in OPTIONAL_TABLES if t in available]
    schemas = {name: inspector.get_columns(name) for name in names}
    for table, required in REQUIRED_COLUMNS.items():
        actual = {column["name"] for column in schemas[table]}
        absent = sorted(required - actual)
        if absent:
            raise RuntimeError(f"{table} is missing required columns: {', '.join(absent)}")
    return schemas


def _tmdl_type(sql_type: Any) -> str:
    name = type(sql_type).__name__.lower()
    rendered = str(sql_type).lower()
    if any(x in name for x in ("datetime", "timestamp", "date")):
        return "dateTime"
    if "bool" in name or "tinyint(1)" in rendered:
        return "boolean"
    if any(x in name for x in ("float", "double", "real")):
        return "double"
    if any(x in name for x in ("decimal", "numeric")):
        return "decimal"
    if "int" in name:
        return "int64"
    return "string"


def _hidden_column(table: str, column: str) -> bool:
    return table.startswith("raw_") or (table == "pipeline_run_log" and column == "run_id")


def _is_boolean_column(column: str, sql_type: Any) -> bool:
    """Recognise MySQL boolean flags, commonly reflected as TINYINT(1)."""
    name = column.lower()
    sql_name = type(sql_type).__name__.lower()
    rendered = str(sql_type).lower()
    return (
        name.startswith("is_")
        or name.endswith("_passed")
        or "bool" in sql_name
        or "tinyint(1)" in rendered
    )


def _build_model_tmdl(tables: list[str]) -> str:
    lines = [
        "model Model",
        "\tculture: en-US",
        "\tdefaultPowerBIDataSourceVersion: powerBI_V3",
        "",
    ]
    lines.extend(f"ref table {_identifier(table)}" for table in tables)
    lines += ["ref table _Measures", "", "annotation __PBI_TimeIntelligenceEnabled = 0"]
    return "\n".join(lines)


def _build_expressions_tmdl() -> str:
    server = f"{config.MYSQL_HOST}:{config.MYSQL_PORT}"
    return (
        f"expression MySQLServer = {_m_quote(server)} meta "
        '[IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
        f"\tlineageTag: {_guid()}\n\n"
        f"expression MySQLDatabase = {_m_quote(DATABASE)} meta "
        '[IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]\n'
        f"\tlineageTag: {_guid()}"
    )


def _build_table_tmdl(table: str, columns: list[dict[str, Any]]) -> str:
    lines = [f"table {_identifier(table)}", f"\tlineageTag: {_guid()}"]
    if table.startswith("raw_"):
        lines.append("\tisHidden")
    lines.append("")
    for column in columns:
        name = str(column["name"])
        lines += [
            f"\tcolumn {_identifier(name)}",
            f"\t\tdataType: {'boolean' if _is_boolean_column(name, column['type']) else _tmdl_type(column['type'])}",
            "\t\tsummarizeBy: none",
            f"\t\tsourceColumn: {name}",
            f"\t\tlineageTag: {_guid()}",
        ]
        if _hidden_column(table, name):
            lines.append("\t\tisHidden")
        lines.append("")
    lines += [
        f"\tpartition {_identifier(table)} = m",
        "\t\tmode: import",
        "\t\tsource =",
        "\t\t\t\tlet",
        "\t\t\t\t\tSource = MySQL.Database(MySQLServer, MySQLDatabase, [ReturnSingleDatabase=true]),",
        f"\t\t\t\t\tTargetTable = Source{{[Schema=MySQLDatabase,Item={_m_quote(table)}]}}[Data]",
        "\t\t\t\tin",
        "\t\t\t\t\tTargetTable",
        "",
        "\tannotation PBI_ResultType = Table",
        "\tannotation PBI_NavigationStepName = Navigation",
    ]
    return "\n".join(lines)


def _build_measures(schemas: dict[str, list[dict[str, Any]]]) -> tuple[str, set[str]]:
    cols = {t: {c["name"] for c in cs} for t, cs in schemas.items()}
    measures: list[tuple[str, str, str]] = []

    def has(table: str, *names: str) -> bool:
        return table in cols and all(name in cols[table] for name in names)

    def add(name: str, dax: str, fmt: str = "#,##0") -> None:
        measures.append((name, dax, fmt))

    s = "fact_order_summary"
    r = "fact_order_payment_reconciliation"
    p = "fact_order_payments"
    i = "fact_order_items"

    if has(s, "order_id"):
        add("Total Orders", f"DISTINCTCOUNT({_dax_col(s, 'order_id')})")
    if has(s, "total_order_items_value"):
        add("Total Order Value (BRL)", f"SUM({_dax_col(s, 'total_order_items_value')})", '#,##0.00;-#,##0.00;0.00')
    if has(s, "total_payment_value"):
        add("Total Payment Value (BRL)", f"SUM({_dax_col(s, 'total_payment_value')})", '#,##0.00;-#,##0.00;0.00')
    if has(s, "total_order_items_value", "order_id"):
        add("Average Order Value (BRL)", "DIVIDE([Total Order Value (BRL)], [Total Orders], 0)", '#,##0.00;-#,##0.00;0.00')
    if has(s, "total_item_price"):
        add("Total Item Price (BRL)", f"SUM({_dax_col(s, 'total_item_price')})", '#,##0.00;-#,##0.00;0.00')
    if has(s, "total_freight"):
        add("Total Freight (BRL)", f"SUM({_dax_col(s, 'total_freight')})", '#,##0.00;-#,##0.00;0.00')

    # Metric-specific eligibility: missing item records affect item analytics,
    # while payment validation is handled independently from item eligibility.
    if has(s, "order_id", "is_item_analytics_eligible"):
        eligible_filter = f"{_dax_col(s, 'is_item_analytics_eligible')} = TRUE()"
        add("Eligible Item Orders", f"CALCULATE(DISTINCTCOUNT({_dax_col(s, 'order_id')}), {eligible_filter})")
        add("Excluded Item Orders", f"CALCULATE(DISTINCTCOUNT({_dax_col(s, 'order_id')}), {_dax_col(s, 'is_item_analytics_eligible')} = FALSE())")
        add("Item Analytics Eligibility Rate", "DIVIDE([Eligible Item Orders], [Total Orders], 0)", "0.0%")
    if has(s, "item_analytics_order_value", "is_item_analytics_eligible"):
        add("Eligible Item Order Value (BRL)", f"CALCULATE(SUM({_dax_col(s, 'item_analytics_order_value')}), {_dax_col(s, 'is_item_analytics_eligible')} = TRUE())", '#,##0.00;-#,##0.00;0.00')
    if has(s, "item_analytics_price", "is_item_analytics_eligible"):
        add("Eligible Item Price (BRL)", f"CALCULATE(SUM({_dax_col(s, 'item_analytics_price')}), {_dax_col(s, 'is_item_analytics_eligible')} = TRUE())", '#,##0.00;-#,##0.00;0.00')
    if has(s, "item_analytics_freight", "is_item_analytics_eligible"):
        add("Eligible Item Freight (BRL)", f"CALCULATE(SUM({_dax_col(s, 'item_analytics_freight')}), {_dax_col(s, 'is_item_analytics_eligible')} = TRUE())", '#,##0.00;-#,##0.00;0.00')
    if has(s, "is_payment_analytics_eligible", "order_id"):
        add("Eligible Payment Orders", f"CALCULATE(DISTINCTCOUNT({_dax_col(s, 'order_id')}), {_dax_col(s, 'is_payment_analytics_eligible')} = TRUE())")
        add("Excluded Payment Orders", f"CALCULATE(DISTINCTCOUNT({_dax_col(s, 'order_id')}), {_dax_col(s, 'is_payment_analytics_eligible')} = FALSE())")
    if has(s, "validated_payment_value"):
        add("Validated Payment Value (BRL)", f"SUM({_dax_col(s, 'validated_payment_value')})", '#,##0.00;-#,##0.00;0.00')
    if has(s, "excluded_payment_value"):
        add("Excluded Payment Value (BRL)", f"SUM({_dax_col(s, 'excluded_payment_value')})", '#,##0.00;-#,##0.00;0.00')

    if has(r, "order_id", "recon_status"):
        add("Reconciled Orders", f"DISTINCTCOUNT({_dax_col(r, 'order_id')})")
        add("Matched Orders", f"CALCULATE(DISTINCTCOUNT({_dax_col(r, 'order_id')}), {_dax_col(r, 'recon_status')} = \"MATCHED\")")
        add("Exception Orders", f"CALCULATE(DISTINCTCOUNT({_dax_col(r, 'order_id')}), {_dax_col(r, 'recon_status')} <> \"MATCHED\")")
        add("Reconciliation Match Rate", "DIVIDE([Matched Orders], [Reconciled Orders], 0)", "0.0%")
        for status, label in [
            ("MISSING_ITEMS", "Orders Missing Items"),
            ("MISSING_PAYMENTS", "Orders Missing Payments"),
            ("VALUE_MISMATCH", "Orders With Value Mismatch"),
            ("MISSING_ITEMS_AND_PAYMENTS", "Orders Missing Both Records"),
        ]:
            add(label, f"CALCULATE(DISTINCTCOUNT({_dax_col(r, 'order_id')}), {_dax_col(r, 'recon_status')} = \"{status}\")")
    if has(r, "payment_item_variance"):
        add("Payment-Item Variance (BRL)", f"SUM({_dax_col(r, 'payment_item_variance')})", '#,##0.00;-#,##0.00;0.00')
    if has(p, "payment_value"):
        add("Payment Transaction Value (BRL)", f"SUM({_dax_col(p, 'payment_value')})", '#,##0.00;-#,##0.00;0.00')
    if has(p, "order_id"):
        add("Payment Records", f"COUNTROWS({_dax_table(p)})")
    if has(i, "order_item_id"):
        add("Order Item Records", f"COUNTROWS({_dax_table(i)})")
    if "quarantine_rows" in cols:
        add("Quarantined Records", "COALESCE(COUNTROWS('quarantine_rows'), 0)")
    if "pipeline_run_log" in cols and "run_id" in cols["pipeline_run_log"]:
        add("Pipeline Runs", "COUNTROWS('pipeline_run_log')")

    if not measures:
        raise RuntimeError("No compatible measures could be created from the discovered MySQL schema.")

    lines = ["table _Measures", f"\tlineageTag: {_guid()}", ""]
    for name, expression, fmt in measures:
        lines += [
            f"\tmeasure '{name.replace(chr(39), chr(39)*2)}' = {expression}",
            f"\t\tformatString: {fmt}",
            f"\t\tlineageTag: {_guid()}",
            "",
        ]
    lines += ["\tpartition _Measures = calculated", "\t\tmode: import", '\t\tsource = Row("Status", "Active")']
    return "\n".join(lines), {name for name, _, _ in measures}


def _build_relationships(schemas: dict[str, list[dict[str, Any]]]) -> str:
    cols = {t: {c["name"] for c in cs} for t, cs in schemas.items()}
    pairs = [
        ("rel_order_customer", "fact_order_summary", "customer_id", "dim_customer", "customer_id"),
        ("rel_order_purchase_date", "fact_order_summary", "order_purchase_date_key", "dim_date", "date_key"),
        ("rel_payments_order", "fact_order_payments", "order_id", "fact_order_summary", "order_id"),
        ("rel_items_order", "fact_order_items", "order_id", "fact_order_summary", "order_id"),
        ("rel_reconciliation_order", "fact_order_payment_reconciliation", "order_id", "fact_order_summary", "order_id"),
        ("rel_exceptions_order", "reconciliation_exceptions", "order_id", "fact_order_summary", "order_id"),
    ]
    lines: list[str] = []
    for name, ft, fc, tt, tc in pairs:
        if ft in cols and tt in cols and fc in cols[ft] and tc in cols[tt]:
            lines += [
                f"relationship {name}",
                f"\tfromColumn: {_identifier(ft)}.{_identifier(fc)}",
                f"\ttoColumn: {_identifier(tt)}.{_identifier(tc)}",
                "\tcrossFilteringBehavior: oneDirection",
                "",
            ]
    return "\n".join(lines).strip()


def _bound_visual(name: str, kind: str, pos: dict[str, int], bindings: list[tuple[str, str, str]]) -> dict[str, Any]:
    aliases: dict[str, str] = {}
    from_items, select_items, projections = [], [], {}
    for role, table, field in bindings:
        if table not in aliases:
            alias = f"t{len(aliases)}"
            aliases[table] = alias
            from_items.append({"Name": alias, "Entity": table, "Type": 0})
        alias = aliases[table]
        ref = f"{table}.{field}"
        expression = (
            {"Measure": {"Expression": {"SourceRef": {"Source": alias}}, "Property": field}}
            if table == "_Measures"
            else {"Column": {"Expression": {"SourceRef": {"Source": alias}}, "Property": field}}
        )
        select_items.append({**expression, "Name": ref, "NativeReferenceName": field})
        projections.setdefault(role, []).append({"queryRef": ref, "active": True})
    payload = {
        "name": name,
        "layouts": [{"id": 0, "position": pos}],
        "singleVisual": {
            "visualType": kind,
            "projections": projections,
            "prototypeQuery": {"Version": 2, "From": from_items, "Select": select_items},
            "drillFilterOtherVisuals": True,
        },
    }
    return {
        "x": pos["x"], "y": pos["y"], "z": pos.get("z", 0),
        "width": pos["width"], "height": pos["height"], "tabOrder": pos.get("tabOrder", 0),
        "config": json.dumps(payload, separators=(",", ":")), "filters": "[]",
    }


def _textbox(title: str, name: str) -> dict[str, Any]:
    pos = {"x": 24, "y": 16, "z": 1000, "width": 1232, "height": 58, "tabOrder": 0}
    payload = {
        "name": name,
        "layouts": [{"id": 0, "position": pos}],
        "singleVisual": {
            "visualType": "textbox",
            "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": [{
                "value": title,
                "textStyle": {"fontWeight": "bold", "fontSize": "19pt", "color": "#17365D"},
            }]}]}}]},
        },
    }
    return {
        "x": pos["x"], "y": pos["y"], "z": pos["z"], "width": pos["width"],
        "height": pos["height"], "tabOrder": pos["tabOrder"],
        "config": json.dumps(payload, separators=(",", ":")), "filters": "[]",
    }


def _page_visuals(index: int, schemas: dict[str, list[dict[str, Any]]], measures: set[str]) -> list[dict[str, Any]]:
    cols = {t: {c["name"] for c in cs} for t, cs in schemas.items()}
    result = [_textbox(PAGES[index - 1], f"page_title_{index}")]
    serial = index * 100

    def add(kind: str, x: int, y: int, w: int, h: int, bindings: list[tuple[str, str, str]]) -> None:
        nonlocal serial
        for _, table, field in bindings:
            if (table == "_Measures" and field not in measures) or (table != "_Measures" and field not in cols.get(table, set())):
                return
        serial += 1
        pos = {"x": x, "y": y, "z": serial, "width": w, "height": h, "tabOrder": serial}
        result.append(_bound_visual(f"visual_{serial:04d}", kind, pos, bindings))

    def card(measure: str, x: int, width: int = 270) -> None:
        add("card", x, 92, width, 105, [("Values", "_Measures", measure)])

    def add_cards(card_specs: list[tuple[str, int]]) -> None:
        for measure_name, x_position in card_specs:
            card(measure_name, x_position)

    if index == 1:
        add_cards([
            ("Total Orders", 40), ("Total Order Value (BRL)", 340),
            ("Total Payment Value (BRL)", 640), ("Average Order Value (BRL)", 940),
        ])
        if "year_month" in cols.get("dim_date", set()) and "order_purchase_date_key" in cols.get("fact_order_summary", set()):
            add("lineChart", 40, 225, 590, 250, [
                ("Category", "dim_date", "year_month"),
                ("Y", "_Measures", "Total Order Value (BRL)"),
                ("Y", "_Measures", "Total Payment Value (BRL)"),
            ])
        elif "order_purchase_timestamp" in cols.get("fact_order_summary", set()):
            add("lineChart", 40, 225, 590, 250, [
                ("Category", "fact_order_summary", "order_purchase_timestamp"),
                ("Y", "_Measures", "Total Order Value (BRL)"),
            ])
        if "payment_type" in cols.get("fact_order_payments", set()):
            add("donutChart", 650, 225, 590, 250, [
                ("Category", "fact_order_payments", "payment_type"),
                ("Y", "_Measures", "Payment Transaction Value (BRL)"),
            ])
        elif "order_status" in cols.get("fact_order_summary", set()):
            add("donutChart", 650, 225, 590, 250, [
                ("Category", "fact_order_summary", "order_status"),
                ("Y", "_Measures", "Total Orders"),
            ])
        if "order_status" in cols.get("fact_order_summary", set()):
            add("tableEx", 40, 495, 1200, 180, [
                ("Values", "fact_order_summary", "order_status"),
                ("Values", "_Measures", "Total Orders"),
                ("Values", "_Measures", "Total Order Value (BRL)"),
                ("Values", "_Measures", "Total Payment Value (BRL)"),
            ])

    elif index == 2:
        add_cards([
            ("Matched Orders", 40), ("Exception Orders", 340),
            ("Reconciliation Match Rate", 640), ("Payment-Item Variance (BRL)", 940),
        ])
        if "recon_status" in cols.get("fact_order_payment_reconciliation", set()):
            add("clusteredBarChart", 40, 225, 560, 250, [
                ("Category", "fact_order_payment_reconciliation", "recon_status"),
                ("Y", "_Measures", "Reconciled Orders"),
            ])
        table = "fact_order_payment_reconciliation"
        candidates = [
            "order_id", "recon_status", "expected_order_value",
            "actual_payment_value", "payment_item_variance", "exception_notes",
        ]
        detail = [("Values", table, f) for f in candidates if f in cols.get(table, set())]
        if detail:
            add("tableEx", 625, 225, 615, 450, detail)
        if "order_status" in cols.get("fact_order_summary", set()):
            add("donutChart", 40, 495, 560, 180, [
                ("Category", "fact_order_summary", "order_status"),
                ("Y", "_Measures", "Total Orders"),
            ])

    else:
        add_cards([
            ("Total Orders", 40), ("Reconciled Orders", 340),
            ("Quarantined Records", 640), ("Pipeline Runs", 940),
        ])
        # Eligibility measures are generated in the semantic model when the
        # live schema contains the corresponding fields; no unsupported KPI is fabricated.
        if "recon_status" in cols.get("fact_order_payment_reconciliation", set()):
            add("donutChart", 40, 225, 560, 250, [
                ("Category", "fact_order_payment_reconciliation", "recon_status"),
                ("Y", "_Measures", "Reconciled Orders"),
            ])
        if "pipeline_run_log" in cols:
            candidates = [
                "run_started_at", "run_completed_at", "raw_rows_read",
                "clean_rows_used", "quarantined_rows_count",
                "verification_passed", "status_message",
            ]
            bindings = [("Values", "pipeline_run_log", f) for f in candidates if f in cols["pipeline_run_log"]]
            if bindings:
                add("tableEx", 625, 225, 615, 450, bindings)
        if "order_id" in cols.get("reconciliation_exceptions", set()):
            candidates = ["order_id", "order_status", "reconciliation_status", "item_payment_difference", "item_analytics_status", "payment_analytics_status", "is_item_analytics_eligible", "is_payment_analytics_eligible"]
            bindings = [("Values", "reconciliation_exceptions", f) for f in candidates if f in cols["reconciliation_exceptions"]]
            if bindings:
                add("tableEx", 40, 495, 560, 180, bindings)
    return result


def _validate_model(model_dir: Path, tables: list[str]) -> None:
    pbism = model_dir / "definition.pbism"
    definition = model_dir / "definition"
    if not pbism.is_file() or not (definition / "model.tmdl").is_file():
        raise FileNotFoundError("Semantic model metadata or model.tmdl is missing.")
    version = str(json.loads(pbism.read_text(encoding="utf-8")).get("version", ""))
    if not version or int(version.split(".", 1)[0]) < 4:
        raise ValueError(f"TMDL requires definition.pbism version 4.0+; found {version!r}.")
    if (model_dir / "model.bim").exists():
        raise FileExistsError("A legacy model.bim exists beside the TMDL model; move it out before opening.")
    missing = [t for t in tables + ["_Measures"] if not (definition / "tables" / f"{t}.tmdl").is_file()]
    if missing:
        raise FileNotFoundError("Missing TMDL files: " + ", ".join(missing))
    model_text = (definition / "model.tmdl").read_text(encoding="utf-8")
    if any(line.startswith("\tref table ") for line in model_text.splitlines()):
        raise ValueError("model.tmdl ref table declarations must begin at column 1.")


def _validate_report(report_dir: Path, model_dir: Path) -> None:
    pbir_path = report_dir / "definition.pbir"
    report_path = report_dir / "report.json"
    if not pbir_path.is_file() or not report_path.is_file():
        raise FileNotFoundError("Report definition.pbir or report.json is missing.")
    pbir = json.loads(pbir_path.read_text(encoding="utf-8"))
    model_path = (report_dir / pbir["datasetReference"]["byPath"]["path"]).resolve()
    if model_path != model_dir.resolve():
        raise ValueError(f"Report-to-model path mismatch: {model_path}")
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if [p.get("displayName") for p in report.get("sections", [])] != PAGES:
        raise ValueError("Generated report pages do not match the required Olist page list.")
    for page in report["sections"]:
        data_visuals = 0
        for container in page.get("visualContainers", []):
            visual = json.loads(container.get("config", "{}")).get("singleVisual", {})
            if visual.get("visualType") != "textbox":
                data_visuals += 1
                if not visual.get("prototypeQuery", {}).get("Select"):
                    raise ValueError(f"A visual on {page.get('displayName')} has no field bindings.")
        if data_visuals == 0:
            raise ValueError(f"Page {page.get('displayName')} has no data visuals.")




def run_scaffold_pbip() -> ScaffoldPBIPResult:
    if not DATABASE:
        raise RuntimeError("MYSQL_DATABASE is empty in config.py.")

    PBIP_ROOT.mkdir(parents=True, exist_ok=True)
    root = PBIP_ROOT
    model_dir = root / f"{PROJECT_NAME}.SemanticModel"
    report_dir = root / f"{PROJECT_NAME}.Report"
    pbip_file = root / f"{PROJECT_NAME}.pbip"

    print("\n========== OLIST POWER BI GENERATOR ==========")
    print(f"Database: {DATABASE}")
    print(f"Server:   {config.MYSQL_HOST}:{config.MYSQL_PORT}")

    engine = get_mysql_engine()
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("SELECT 1")
        schemas = discover_schema(engine)
    finally:
        engine.dispose()

    tables = list(schemas)
    print("\nLive MySQL schema discovered:")
    for table, columns in schemas.items():
        print(f"  {table:<44} {len(columns):>3} columns")

    
    if model_dir.exists():
        shutil.rmtree(model_dir)
    if report_dir.exists():
        shutil.rmtree(report_dir)

    _write_json(pbip_file, {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{PROJECT_NAME}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    })

    _write_json(model_dir / "definition.pbism", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
        "version": "4.0",
        "settings": {},
    })
    definition = model_dir / "definition"
    tables_dir = definition / "tables"
    _write_text(definition / "database.tmdl", "database\n\tcompatibilityLevel: 1567")
    _write_text(definition / "model.tmdl", _build_model_tmdl(tables))
    _write_text(definition / "expressions.tmdl", _build_expressions_tmdl())
    _write_text(definition / "relationships.tmdl", _build_relationships(schemas))

    measure_text, measure_names = _build_measures(schemas)
    _write_text(tables_dir / "_Measures.tmdl", measure_text)
    for table, columns in schemas.items():
        _write_text(tables_dir / f"{table}.tmdl", _build_table_tmdl(table, columns))
    _validate_model(model_dir, tables)

    _write_json(report_dir / "definition.pbir", {
        "version": "1.0",
        "datasetReference": {
            "byPath": {"path": f"../{PROJECT_NAME}.SemanticModel"},
            "byConnection": None,
        },
    })

    sections = []
    for index, title in enumerate(PAGES, start=1):
        sections.append({
            "id": index - 1,
            "name": f"Page{index:02d}",
            "displayName": title,
            "filters": "[]",
            "ordinal": index - 1,
            "visualContainers": _page_visuals(index, schemas, measure_names),
            "config": "{}",
            "displayOption": 1,
            "width": 1280,
            "height": 720,
        })

    report_payload = {
        "config": json.dumps({
            "version": "5.55",
            "themeCollection": {
                "baseTheme": {"name": "CY24SU06", "version": "5.55", "type": 2}
            },
            "activeSectionIndex": 0,
            "defaultDrillFilterOtherVisuals": True,
        }, separators=(",", ":")),
        "layoutOptimization": 0,
        "sections": sections,
    }
    _write_json(report_dir / "report.json", report_payload)
    _validate_report(report_dir, model_dir)

    print("\nPages generated:")
    for page in sections:
        print(f"  {page['displayName']}: {len(page['visualContainers']) - 1} data visuals")
    print("\nMeasures generated:")
    for name in sorted(measure_names):
        print(f"  {name}")
    print("\nPBIP structure validated.")
    print(f"PBIP:           {pbip_file}")
    print(f"Semantic model: {model_dir}")
    print(f"Report:         {report_dir}")

    return ScaffoldPBIPResult(
        pbip_file=pbip_file,
        semantic_model_dir=model_dir,
        report_dir=report_dir,
        
        pages_created=PAGES.copy(),
        tables_included=tables,
    )


if __name__ == "__main__":
    result = run_scaffold_pbip()
    print("\n========== GENERATION SUMMARY ==========")
    print(f"PBIP file:       {result.pbip_file}")
    print(f"Tables included: {len(result.tables_included)}")
    print(f"Pages created:   {len(result.pages_created)}")

    print("========================================")
