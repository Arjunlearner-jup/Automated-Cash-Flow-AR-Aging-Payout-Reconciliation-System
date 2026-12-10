# Automated-Cash-Flow-AR-Aging-Payout-Reconciliation-System

A Python ETL project that ingests the public Olist e-commerce orders, order items, and payment datasets. It validates source rows, builds reporting tables, compares item totals with payment totals, exports CSV outputs, and can load the results into MySQL for Power BI.

> **Scope:** This project reconciles recorded Olist order items with recorded Olist payment values. The source data does not establish real processor payouts, bank settlements, contractual accounts-receivable aging, or true days sales outstanding. `verification_passed` is deliberately recorded as `FALSE` because independent validation is not run by this pipeline. Treat all outputs as analytical results from the supplied data, not verified financial records.

## Requirements

- Python 3.10 or later
- MySQL 8.0 or later (optional if running with `--skip-mysql`)
- Power BI Desktop (optional; only needed to open the generated PBIP project)
- The three Olist CSV input files listed below

## Project layout

```text
main.py                 Pipeline entry point
config.py               Paths, MySQL environment variables, and reconciliation rules
schema.sql              MySQL schema / run-log table
requirements.txt        Python dependencies
src/
  ingest.py             Read, normalize, validate, and quarantine source records
  enrich_finance.py     Build customer/date dimensions and order/payment/item facts
  reconcile_payouts.py  Compare item and payment values and classify exceptions
  load_mysql.py         Initialize and load MySQL reporting tables
  scaffold_pbip.py      Generate a Power BI project from the live MySQL schema
data/                   Input CSV files (place them here)
outputs/
  quarantine/           Invalid source rows and reasons
  reports/              Processed CSV exports
pbip/                   Generated Power BI PBIP project
```

## 1. Create and activate a virtual environment

Run commands from the project root (the directory containing `main.py`).

### Windows PowerShell

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks activation, use this for the current terminal session, then activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

### macOS / Linux

```bash
python3 -m venv .venv
source .venv/bin/activate
```

## 2. Install `requirements.txt`

With the virtual environment activated, upgrade pip and install all project dependencies:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

`requirements.txt` installs pandas, numpy, SQLAlchemy, PyMySQL, and fpdf2. There is no separate requirements execution step; `pip install -r requirements.txt` installs them into the active Python environment.

## 3. Add the source data

Place these Olist CSV files in the `data/` directory:

```text
data/olist_orders_dataset.csv
data/olist_order_payments_dataset.csv
data/olist_order_items_dataset.csv
```

The filenames and paths are configured in `config.py`. Do not commit private or customer-identifying data. The Olist dataset is public, but its customer identifiers should still be handled thoughtfully when publishing derived files.

## 4. Configure MySQL environment variables

MySQL loading is enabled by default. Start MySQL, create/use a database user with permission to create tables and insert data, and set these variables before running the pipeline. Environment variables override the defaults in `config.py`.

### Windows PowerShell (current terminal only)

```powershell
$env:MYSQL_HOST = "localhost"
$env:MYSQL_PORT = "3306"
$env:MYSQL_USER = "root"
$env:MYSQL_PASSWORD = "your-local-password"
$env:MYSQL_DATABASE = "olist_order_payment_engine"
```

### macOS / Linux (current terminal only)

```bash
export MYSQL_HOST="localhost"
export MYSQL_PORT="3306"
export MYSQL_USER="root"
export MYSQL_PASSWORD="your-local-password"
export MYSQL_DATABASE="olist_order_payment_engine"
```

Set `MYSQL_PASSWORD` to your own local MySQL password. Do not put real passwords in source control or share terminal screenshots containing secrets. These commands apply only to the current terminal session; set them again in a new terminal. `MYSQL_DATABASE` defaults to `olist_order_payment_engine`.

## 5. Run the ETL pipeline

With the environment active, dependencies installed, input files in place, and MySQL configured and running, execute from the project root:

```bash
python main.py
```

The run sequence is:

1. Ingest and validate orders, payments, and order items.
2. Write rejected rows to the quarantine output.
3. Build customer/date dimensions and order, payment, and item reporting data.
4. Reconcile expected order values against payment values and classify exceptions.
5. Export processed CSV files under `outputs/reports/` (unless skipped).
6. Load the tables into MySQL (unless skipped); the MySQL loader also records the run as not independently validated.

To run ETL and CSV exports without MySQL:

```bash
python main.py --skip-mysql
```

To skip CSV exports as well:

```bash
python main.py --skip-mysql --skip-exports
```

Available options:

```text
--skip-exports   Do not write processed CSV outputs
--skip-mysql     Do not initialize/load MySQL
```

The pipeline creates required output directories automatically. Review the console summary and quarantined records after a run. Re-running refreshes the reporting data through the MySQL loader; inspect `src/load_mysql.py` before using it against a database containing data you need to preserve.

## 6. Generate the Power BI project (optional)

Run the ETL with MySQL enabled first so the database tables exist. Then, from the project root:

```bash
python -m src.scaffold_pbip
```

The generator connects to the configured MySQL database, discovers its schema, and creates the PBIP report, semantic model, and report pages under `pbip/`. Open the generated `.pbip` file in Power BI Desktop and configure/confirm the MySQL connection as prompted. Power BI Desktop is needed to view and interact with the report.

## Outputs

- `outputs/quarantine/olist_quarantine.csv` — rejected source rows and reasons
- `outputs/reports/clean_orders.csv`, `clean_payments.csv`, `clean_order_items.csv` — cleaned input facts
- `outputs/reports/customer_summary.csv`, `date_dimension.csv`, `order_summary.csv` — dimensions and summaries
- `outputs/reports/order_payment_reconciliation.csv` — order-level comparison and status
- `outputs/reports/reconciliation_exceptions.csv` — orders classified as exceptions
- `pbip/olist_order_payment_engine.pbip` and companion folders — generated Power BI project

## Checked for Data consistency

Checked the output, validated. Used a script to verify the descrepanicies, resolved the descrepancies to show analytics with actual data and not simulated data.
