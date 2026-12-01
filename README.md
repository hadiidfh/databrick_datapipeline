# Berka Medallion ETL on Databricks

This is a Bronze → Silver → Gold data pipeline built on Databricks (Unity Catalog, Delta Lake, PySpark). It turns the 8 raw CSV files of the **Berka Czech banking dataset** into clean tables, a star schema and customer-behaviour data marts.

**Goal:** understand customer behaviour to improve customer service: who the customers are, how they use their accounts, which products they hold, and which segments need different service.

## Dataset

The Berka dataset (PKDD'99 Discovery Challenge) covers a Czech bank's clients, accounts, transactions, loans and cards from 1993 to 1998.

| Table | Rows | Description |
| --- | ---: | --- |
| account | 4,500 | Bank accounts |
| client | 5,369 | Clients (gender and birth date are encoded in `birth_number`) |
| disp | 5,369 | Links clients to accounts (owner / disponent) |
| order | 6,471 | Standing payment orders |
| trans | 1,056,320 | Transactions |
| loan | 682 | Loans |
| card | 892 | Credit cards |
| district | 77 | District demographics |

## Project structure

```text
.
├── Bronze.py   # Load raw CSV files into Delta tables
├── Silver.py   # Clean, validate and quarantine bad rows
├── Gold.py     # Build the star schema and data marts
└── README.md
```

## Pipeline layers

### Bronze
- Loads each CSV into its own Delta table, keeping every value as a string.
- No cleaning or changes; it only adds `_source_file`, `_ingested_at` and `_corrupt_record`.
- Checks that row counts match the expected numbers.

### Silver
- Runs two data quality checkpoints: one on the raw structure, one after cleaning.
- Cleans the data: casts types, fixes dates, translates Czech codes to English and decodes gender and birth date.
- Moves rows that fail a critical check to `quarantine_<table>` with the reason, and logs every rule result to `dq_run_log`.
- Confirms that `bronze rows = silver rows + quarantine rows` for every table.

### Gold
- **Dimensions:** `dim_date`, `dim_district`, `dim_client`, `dim_account`, `dim_transaction_type`, `bridge_account_client`
- **Facts:** `fact_transaction`, `fact_loan`, `fact_standing_order`, `fact_account_monthly`
- **Marts:**
  - `mart_customer_360`: one row per account with profile, products, behaviour, RFM score and segment
  - `mart_segment_summary`: segments by region
  - `mart_district_service`: district-level service metrics
  - `mart_product_opportunity`: product offers per account
  - `mart_monthly_activity`: monthly activity trends by region

## Catalog layout

| Layer | Location |
| --- | --- |
| Raw files | `/Volumes/berka_data_pipeline/bronze_layer/data_source` |
| Bronze | `berka_data_pipeline.bronze_layer` |
| Silver | `berka_data_pipeline.silver_layer` |
| Quarantine | `berka_data_pipeline.quarantine_data` |
| Gold | `berka_data_pipeline.gold_layer` |

## Key data issues handled

- **Dates:** `yymmdd` values would parse as the 2090s, so they are parsed with a `19` prefix instead.
- **Gender:** women's birth month is stored as month + 50 and is decoded.
- **Unknown code:** transaction type `VYBER` is treated as a debit and flagged.
- **Missing district values:** the two `?` values are filled in and flagged.
- **Join traps:** transactions are summed per account before joining, so money is never double-counted.
- **Recency:** measured against `1999-01-01`, not today's date.

## How to run

1. Upload the 8 CSV files to `/Volumes/berka_data_pipeline/bronze_layer/data_source`.
2. Use a classic cluster on DBR 14.3 LTS or newer.
3. Run the scripts in order: `Bronze.py` → `Silver.py` → `Gold.py` (for example, as a Databricks Workflow with three tasks).

All scripts can be re-run safely and give the same result each time.

## Tech stack

Databricks · Unity Catalog · Delta Lake · PySpark · Python
