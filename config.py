
import os
import getpass
from pathlib import Path


# ============================================================
# BASE PATHS
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
SCHEMA_SQL_PATH = BASE_DIR / "schema.sql"

DATA_DIR = BASE_DIR / "data"
SRC_DIR = BASE_DIR / "src"
OUTPUT_DIR = BASE_DIR / "outputs"
QUARANTINE_DIR = OUTPUT_DIR / "quarantine"
REPORT_DIR = OUTPUT_DIR / "reports"
PBIP_DIR = BASE_DIR / "pbip"


# ============================================================
# OLIST SOURCE FILES
# ============================================================

ORDERS_CSV_PATH = DATA_DIR / "olist_orders_dataset.csv"

PAYMENTS_CSV_PATH = (
    DATA_DIR / "olist_order_payments_dataset.csv"
)

ORDER_ITEMS_CSV_PATH = (
    DATA_DIR / "olist_order_items_dataset.csv"
)

INPUT_FILES = {
    "orders": ORDERS_CSV_PATH,
    "payments": PAYMENTS_CSV_PATH,
    "items": ORDER_ITEMS_CSV_PATH,
}


# ============================================================
# OUTPUT FILES
# ============================================================

QUARANTINE_CSV_PATH = (
    QUARANTINE_DIR / "olist_quarantine.csv"
)

RECONCILIATION_CSV_PATH = (
    REPORT_DIR / "order_payment_reconciliation.csv"
)

RECONCILIATION_EXCEPTIONS_CSV_PATH = (
    REPORT_DIR / "reconciliation_exceptions.csv"
)

PDF_REPORT_PATH = (
    REPORT_DIR / "olist_order_payment_report.pdf"
)

VALIDATION_REPORT_PATH = (
    REPORT_DIR / "data_quality_validation.csv"
)

PBIP_PROJECT_NAME = "olist_order_payment_engine"


# ============================================================
# MYSQL CONNECTION SETTINGS
# ============================================================

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")

MYSQL_PORT = int(
    os.getenv("MYSQL_PORT", "3306")
)

MYSQL_USER = os.getenv("MYSQL_USER", "root")

_mysql_password: str | None = None


def get_mysql_password() -> str:
    """Prompt for the MySQL password without echoing it to the terminal."""
    global _mysql_password
    if _mysql_password is None:
        _mysql_password = getpass.getpass("MySQL password: ")
    return _mysql_password

MYSQL_DATABASE = os.getenv(
    "MYSQL_DATABASE",
    "olist_order_payment_engine",
)

# ============================================================
# RECONCILIATION RULES
# ============================================================

RECONCILIATION_TOLERANCE = 0.01

# Currency used in the original Olist dataset.
# Monetary values are in Brazilian Real (BRL).
DEFAULT_CURRENCY = "BRL"


# ============================================================
# DATA QUALITY RULES
# ============================================================

REQUIRED_ORDER_ID = "order_id"

ORDER_ITEM_KEY = [
    "order_id",
    "order_item_id",
]

PAYMENT_KEY = [
    "order_id",
    "payment_sequential",
]


# ============================================================
# DIRECTORY CREATION
# ============================================================

def ensure_directories() -> None:

    directories = [
        DATA_DIR,
        SRC_DIR,
        OUTPUT_DIR,
        QUARANTINE_DIR,
        REPORT_DIR,
        PBIP_DIR,
    ]

    for directory in directories:
        directory.mkdir(
            parents=True,
            exist_ok=True,
        )
