from __future__ import annotations

import logging
import sys
import uuid
from datetime import date
from typing import Dict, List, Tuple

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CONFIG: Dict = {
    "catalog": "berka_data_pipeline",
    "schemas": {"bronze": "bronze_layer", "silver": "silver_layer", "quarantine": "quarantine_data"},
    "table_format": "delta",
    "bronze_prefix": "bronze_",
    "silver_prefix": "silver_validated_",
    "quarantine_prefix": "quarantine_",
    "dq_run_log_table": "dq_run_log",

    "processing_order": ["district", "account", "client", "disp", "card", "loan", "order", "trans"],

    "reference_date": date(1999, 1, 1),
    "event_date_min": date(1993, 1, 1),
    "event_date_max": date(1998, 12, 31),
    "birth_date_min": date(1900, 1, 1),
    "century_prefix": "19",
    "date_format": "yyyyMMdd",

    "max_quarantine_pct": 1.0,
    "loan_payment_tolerance": 1.00,
    "expected_quarantine_rows": {"district": 0, "account": 0, "client": 0, "disp": 0,
                                 "card": 0, "loan": 0, "order": 0, "trans": 1},

    "spark_conf": {"spark.sql.legacy.timeParserPolicy": "CORRECTED"},

    "raw_column": "_raw",
    "corrupt_column": "_corrupt_record",
    "source_file_column": "_source_file",
    "ingested_at_column": "_ingested_at",

    "fk_parent_entities": ["district", "account", "client", "disp"],

    "tables": {
        "district": {"pk": "A1", "columns": [f"A{i}" for i in range(1, 17)],
                     "grain": "one row per district"},
        "account": {"pk": "account_id", "columns": ["account_id", "district_id", "frequency", "date"],
                    "grain": "one row per account"},
        "client": {"pk": "client_id", "columns": ["client_id", "birth_number", "district_id"],
                   "grain": "one row per client"},
        "disp": {"pk": "disp_id", "columns": ["disp_id", "client_id", "account_id", "type"],
                 "grain": "one row per disposition (a client's right on an account)"},
        "order": {"pk": "order_id",
                  "columns": ["order_id", "account_id", "bank_to", "account_to", "amount", "k_symbol"],
                  "grain": "one row per standing (permanent) payment order"},
        "trans": {"pk": "trans_id",
                  "columns": ["trans_id", "account_id", "date", "type", "operation", "amount",
                              "balance", "k_symbol", "bank", "account"],
                  "grain": "one row per transaction"},
        "loan": {"pk": "loan_id",
                 "columns": ["loan_id", "account_id", "date", "amount", "duration", "payments", "status"],
                 "grain": "one row per loan"},
        "card": {"pk": "card_id", "columns": ["card_id", "disp_id", "type", "issued"],
                 "grain": "one row per credit card"},
    },

    "patterns": {
        "integer": r"^-?\d+$",
        "decimal": r"^-?\d+(\.\d+)?$",
        "yymmdd": r"^\d{6}$",
        "yymmdd_with_time": r"^\d{6} 00:00:00$",
        "birth_number": r"^\d{6}$",
        "bank_code": r"^[A-Z]{2}$",
    },
    "missing_token": "?",

    "allowed_values": {
        "account": {"frequency": ["POPLATEK MESICNE", "POPLATEK TYDNE", "POPLATEK PO OBRATU"]},
        "disp": {"type": ["OWNER", "DISPONENT"]},
        "trans": {
            "type": ["PRIJEM", "VYDAJ", "VYBER"],
            "operation": ["VKLAD", "VYBER", "VYBER KARTOU", "PREVOD Z UCTU", "PREVOD NA UCET"],
            "k_symbol": ["POJISTNE", "SLUZBY", "UROK", "SANKC. UROK", "SIPO", "DUCHOD", "UVER"],
        },
        "order": {"k_symbol": ["POJISTNE", "SIPO", "LEASING", "UVER"]},
        "loan": {"status": ["A", "B", "C", "D"], "duration": ["12", "24", "36", "48", "60"]},
        "card": {"type": ["classic", "junior", "gold"]},
    },

    "mappings": {
        "frequency": {
            "POPLATEK MESICNE": "monthly_statement",
            "POPLATEK TYDNE": "weekly_statement",
            "POPLATEK PO OBRATU": "statement_after_transaction",
        },
        "trans_type": {"PRIJEM": "credit", "VYDAJ": "debit", "VYBER": "debit"},
        "recoded_trans_types": ["VYBER"],
        "trans_operation": {
            "VKLAD": "cash_deposit",
            "VYBER": "cash_withdrawal",
            "VYBER KARTOU": "card_withdrawal",
            "PREVOD Z UCTU": "incoming_bank_transfer",
            "PREVOD NA UCET": "outgoing_bank_transfer",
        },
        "blank_operation": "interest_credited",
        "k_symbol": {
            "POJISTNE": "insurance_payment",
            "SLUZBY": "statement_fee",
            "UROK": "interest_credited",
            "SANKC. UROK": "sanction_interest",
            "SIPO": "household_payment",
            "DUCHOD": "pension",
            "UVER": "loan_payment",
            "LEASING": "leasing",
        },
        "blank_k_symbol": "not_specified",
        "loan_status": {
            "A": "finished_paid",
            "B": "finished_unpaid",
            "C": "running_ok",
            "D": "running_in_debt",
        },
        "finished_loan_codes": ["A", "B"],
        "default_loan_codes": ["B", "D"],
        "disposition_role": {"OWNER": "owner", "DISPONENT": "disponent"},
        "owner_role": "owner",
        "debit": "debit",
        "bank_internal_purposes": ["interest_credited", "statement_fee", "sanction_interest"],
        "bank_internal_channel": "bank_internal",
        "operation_channel": {
            "cash_deposit": "cash",
            "cash_withdrawal": "cash",
            "card_withdrawal": "card",
            "incoming_bank_transfer": "bank_transfer",
            "outgoing_bank_transfer": "bank_transfer",
            "interest_credited": "bank_internal",
        },
        "female_month_offset": 50,
        "female": "F",
        "male": "M",
    },

    "district_columns": {
        "A1": ("district_id", "INT"),
        "A2": ("district_name", "STRING"),
        "A3": ("region", "STRING"),
        "A4": ("num_inhabitants", "INT"),
        "A5": ("num_municipalities_lt_500", "INT"),
        "A6": ("num_municipalities_500_1999", "INT"),
        "A7": ("num_municipalities_2000_9999", "INT"),
        "A8": ("num_municipalities_gt_10000", "INT"),
        "A9": ("num_cities", "INT"),
        "A10": ("urban_ratio_pct", "DOUBLE"),
        "A11": ("avg_salary", "INT"),
        "A12": ("unemployment_rate_1995", "DOUBLE"),
        "A13": ("unemployment_rate_1996", "DOUBLE"),
        "A14": ("entrepreneurs_per_1000", "INT"),
        "A15": ("crimes_1995", "INT"),
        "A16": ("crimes_1996", "INT"),
    },
    "rate_decimals": 2,
    "per_1000_decimals": 3,
    "money_type": "DECIMAL(12,2)",

    "foreign_keys": {
        "account": {"district_id": ("district", "district_id")},
        "client": {"district_id": ("district", "district_id")},
        "disp": {"client_id": ("client", "client_id"), "account_id": ("account", "account_id")},
        "card": {"disp_id": ("disp", "disp_id")},
        "loan": {"account_id": ("account", "account_id")},
        "order": {"account_id": ("account", "account_id")},
        "trans": {"account_id": ("account", "account_id")},
    },

    "structure_rules": {
        "district": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["A1"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["A1"], "check": "duplicate_key"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL", "columns": ["A1", "A2", "A3"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL",
             "columns": ["A1", "A4", "A5", "A6", "A7", "A8", "A9", "A11", "A14", "A16"], "check": "not_integer"},
            {"rule": "STRUCT_NOT_DECIMAL", "severity": "CRITICAL", "columns": ["A10", "A13"], "check": "not_decimal"},
            {"rule": "STRUCT_NOT_DECIMAL_OR_MISSING_TOKEN", "severity": "CRITICAL", "columns": ["A12", "A15"],
             "check": "not_decimal_or_missing_token"},
        ],
        "account": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["account_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["account_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["account_id", "district_id", "frequency", "date"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL", "columns": ["account_id", "district_id"], "check": "not_integer"},
            {"rule": "STRUCT_BAD_DATE", "severity": "CRITICAL", "columns": ["date"], "check": "bad_yymmdd"},
            {"rule": "STRUCT_DOMAIN", "severity": "CRITICAL", "columns": ["frequency"], "check": "not_allowed_value"},
        ],
        "client": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["client_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["client_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["client_id", "birth_number", "district_id"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL", "columns": ["client_id", "district_id"], "check": "not_integer"},
            {"rule": "STRUCT_BAD_BIRTH_NUMBER", "severity": "CRITICAL", "columns": ["birth_number"], "check": "bad_birth_number"},
        ],
        "disp": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["disp_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["disp_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["disp_id", "client_id", "account_id", "type"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL",
             "columns": ["disp_id", "client_id", "account_id"], "check": "not_integer"},
            {"rule": "STRUCT_DOMAIN", "severity": "CRITICAL", "columns": ["type"], "check": "not_allowed_value"},
        ],
        "card": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["card_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["card_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["card_id", "disp_id", "type", "issued"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL", "columns": ["card_id", "disp_id"], "check": "not_integer"},
            {"rule": "STRUCT_BAD_DATE", "severity": "CRITICAL", "columns": ["issued"], "check": "bad_yymmdd_with_time"},
            {"rule": "STRUCT_DOMAIN", "severity": "CRITICAL", "columns": ["type"], "check": "not_allowed_value"},
        ],
        "loan": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["loan_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["loan_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["loan_id", "account_id", "date", "amount", "duration", "payments", "status"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL",
             "columns": ["loan_id", "account_id", "amount", "duration"], "check": "not_integer"},
            {"rule": "STRUCT_NOT_DECIMAL", "severity": "CRITICAL", "columns": ["payments"], "check": "not_decimal"},
            {"rule": "STRUCT_BAD_DATE", "severity": "CRITICAL", "columns": ["date"], "check": "bad_yymmdd"},
            {"rule": "STRUCT_DOMAIN", "severity": "CRITICAL", "columns": ["status", "duration"], "check": "not_allowed_value"},
        ],
        "order": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["order_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["order_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_CONTENT_DUPLICATE", "severity": "CRITICAL", "columns": ["order_id"], "check": "duplicate_content"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["order_id", "account_id", "bank_to", "account_to", "amount"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL", "columns": ["order_id", "account_id"], "check": "not_integer"},
            {"rule": "STRUCT_NOT_DECIMAL", "severity": "CRITICAL", "columns": ["amount"], "check": "not_decimal"},
            {"rule": "STRUCT_DOMAIN", "severity": "CRITICAL", "columns": ["k_symbol"], "check": "not_allowed_value"},
            {"rule": "STRUCT_BAD_BANK_CODE", "severity": "CRITICAL", "columns": ["bank_to"], "check": "bad_bank_code"},
        ],
        "trans": [
            {"rule": "STRUCT_CORRUPT_RECORD", "severity": "CRITICAL", "columns": ["_corrupt_record"], "check": "is_present"},
            {"rule": "STRUCT_PK_NULL", "severity": "CRITICAL", "columns": ["trans_id"], "check": "is_blank"},
            {"rule": "STRUCT_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["trans_id"], "check": "duplicate_key"},
            {"rule": "STRUCT_CONTENT_DUPLICATE", "severity": "CRITICAL", "columns": ["trans_id"], "check": "duplicate_content"},
            {"rule": "STRUCT_REQUIRED_NULL", "severity": "CRITICAL",
             "columns": ["trans_id", "account_id", "date", "type", "amount", "balance"], "check": "is_blank"},
            {"rule": "STRUCT_NOT_INTEGER", "severity": "CRITICAL", "columns": ["trans_id", "account_id"], "check": "not_integer"},
            {"rule": "STRUCT_NOT_DECIMAL", "severity": "CRITICAL", "columns": ["amount", "balance"], "check": "not_decimal"},
            {"rule": "STRUCT_BAD_DATE", "severity": "CRITICAL", "columns": ["date"], "check": "bad_yymmdd"},
            {"rule": "STRUCT_DOMAIN", "severity": "CRITICAL", "columns": ["type", "operation", "k_symbol"], "check": "not_allowed_value"},
            {"rule": "STRUCT_BAD_BANK_CODE", "severity": "CRITICAL", "columns": ["bank"], "check": "bad_bank_code"},
        ],
    },

    "validation_rules": {
        "district": [
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["district_id"], "check": "key_null_or_duplicate"},
        ],
        "account": [
            {"rule": "VALID_DATE_NULL", "severity": "CRITICAL", "columns": ["account_open_date"], "check": "is_null"},
            {"rule": "VALID_DATE_RANGE", "severity": "CRITICAL", "columns": ["account_open_date"], "check": "outside_event_dates"},
            {"rule": "VALID_UNMAPPED_CODE", "severity": "CRITICAL", "columns": ["statement_frequency"], "check": "is_null"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["account_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["district_id"], "check": "orphan_key"},
        ],
        "client": [
            {"rule": "VALID_DATE_NULL", "severity": "CRITICAL", "columns": ["birth_date"], "check": "is_null"},
            {"rule": "VALID_BIRTH_DATE_RANGE", "severity": "CRITICAL", "columns": ["birth_date"], "check": "outside_birth_dates"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["client_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["district_id"], "check": "orphan_key"},
        ],
        "disp": [
            {"rule": "VALID_UNMAPPED_CODE", "severity": "CRITICAL", "columns": ["disposition_role"], "check": "is_null"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["disp_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["client_id", "account_id"], "check": "orphan_key"},
            {"rule": "VALID_ACCOUNT_OWNER", "severity": "CRITICAL", "columns": ["account_id"], "check": "not_exactly_one_owner"},
        ],
        "card": [
            {"rule": "VALID_DATE_NULL", "severity": "CRITICAL", "columns": ["card_issued_date"], "check": "is_null"},
            {"rule": "VALID_DATE_RANGE", "severity": "CRITICAL", "columns": ["card_issued_date"], "check": "outside_event_dates"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["card_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["disp_id"], "check": "orphan_key"},
            {"rule": "WARN_EVENT_BEFORE_ACCOUNT_OPEN", "severity": "WARNING", "columns": ["card_issued_date"], "check": "before_account_open"},
            {"rule": "WARN_CARD_HOLDER_NOT_OWNER", "severity": "WARNING", "columns": ["disp_id"], "check": "holder_not_owner"},
        ],
        "loan": [
            {"rule": "VALID_DATE_NULL", "severity": "CRITICAL", "columns": ["loan_date"], "check": "is_null"},
            {"rule": "VALID_DATE_RANGE", "severity": "CRITICAL", "columns": ["loan_date"], "check": "outside_event_dates"},
            {"rule": "VALID_UNMAPPED_CODE", "severity": "CRITICAL", "columns": ["loan_status"], "check": "is_null"},
            {"rule": "VALID_NEGATIVE_AMOUNT", "severity": "CRITICAL", "columns": ["amount", "payments"], "check": "zero_or_negative"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["loan_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["account_id"], "check": "orphan_key"},
            {"rule": "WARN_EVENT_BEFORE_ACCOUNT_OPEN", "severity": "WARNING", "columns": ["loan_date"], "check": "before_account_open"},
            {"rule": "WARN_LOAN_PAYMENT_MISMATCH", "severity": "WARNING", "columns": ["amount"], "check": "loan_payment_mismatch"},
        ],
        "order": [
            {"rule": "VALID_UNMAPPED_CODE", "severity": "CRITICAL", "columns": ["order_purpose"], "check": "is_null"},
            {"rule": "VALID_NEGATIVE_AMOUNT", "severity": "CRITICAL", "columns": ["amount"], "check": "zero_or_negative"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["order_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["account_id"], "check": "orphan_key"},
        ],
        "trans": [
            {"rule": "VALID_DATE_NULL", "severity": "CRITICAL", "columns": ["trans_date"], "check": "is_null"},
            {"rule": "VALID_DATE_RANGE", "severity": "CRITICAL", "columns": ["trans_date"], "check": "outside_event_dates"},
            {"rule": "VALID_UNMAPPED_CODE", "severity": "CRITICAL",
             "columns": ["direction", "operation", "trans_purpose"], "check": "is_null"},
            {"rule": "VALID_NEGATIVE_AMOUNT", "severity": "CRITICAL", "columns": ["amount"], "check": "negative"},
            {"rule": "VALID_PK_DUPLICATE", "severity": "CRITICAL", "columns": ["trans_id"], "check": "key_null_or_duplicate"},
            {"rule": "VALID_FK_ORPHAN", "severity": "CRITICAL", "columns": ["account_id"], "check": "orphan_key"},
            {"rule": "WARN_EVENT_BEFORE_ACCOUNT_OPEN", "severity": "WARNING", "columns": ["trans_date"], "check": "before_account_open"},
            {"rule": "WARN_TYPE_RECODED", "severity": "WARNING", "columns": ["is_type_recoded"], "check": "is_true"},
        ],
    },

    "rule_messages": {
        "STRUCT_CORRUPT_RECORD": "is a malformed CSV line",
        "STRUCT_PK_NULL": "primary key is blank",
        "STRUCT_PK_DUPLICATE": "primary key occurs more than once (every copy quarantined)",
        "STRUCT_CONTENT_DUPLICATE": "repeats another row on every non-key column (lowest key kept)",
        "STRUCT_REQUIRED_NULL": "required value is blank",
        "STRUCT_NOT_INTEGER": "is not an integer",
        "STRUCT_NOT_DECIMAL": "is not a decimal number",
        "STRUCT_NOT_DECIMAL_OR_MISSING_TOKEN": "is neither a decimal number nor '?'",
        "STRUCT_BAD_DATE": "is not a valid yymmdd date",
        "STRUCT_BAD_BIRTH_NUMBER": "is not a valid YYMMDD / YY(MM+50)DD birth number",
        "STRUCT_DOMAIN": "is not an allowed code",
        "STRUCT_BAD_BANK_CODE": "is not a two-letter bank code",
        "VALID_DATE_NULL": "is NULL after parsing",
        "VALID_DATE_RANGE": "is outside 1993-01-01 to 1998-12-31",
        "VALID_BIRTH_DATE_RANGE": "is before 1900-01-01 or after the reference date",
        "VALID_UNMAPPED_CODE": "has no English translation",
        "VALID_NEGATIVE_AMOUNT": "is negative (or zero where a positive value is required)",
        "VALID_PK_DUPLICATE": "primary key is NULL or duplicated after casting",
        "VALID_FK_ORPHAN": "has no matching row in the validated parent table",
        "VALID_ACCOUNT_OWNER": "account does not have exactly one owner",
        "WARN_EVENT_BEFORE_ACCOUNT_OPEN": "is earlier than the account open date",
        "WARN_LOAN_PAYMENT_MISMATCH": "differs from duration x payments by more than 1.00",
        "WARN_CARD_HOLDER_NOT_OWNER": "card holder is not the account owner",
        "WARN_TYPE_RECODED": "undocumented type VYBER recoded to debit",
    },

    "logger_name": "berka.silver",
    "log_format": "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
}

LOG = logging.getLogger(CONFIG["logger_name"])


def configure_logging() -> None:
    if not LOG.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(CONFIG["log_format"]))
        LOG.addHandler(handler)
    LOG.setLevel(logging.INFO)
    LOG.propagate = False


def quote_name(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def table_name(layer: str, table: str) -> str:
    return ".".join(quote_name(p) for p in (CONFIG["catalog"], CONFIG["schemas"][layer], table))


def bronze_table(entity: str) -> str:
    return table_name("bronze", CONFIG["bronze_prefix"] + entity)


def silver_table(entity: str) -> str:
    return table_name("silver", CONFIG["silver_prefix"] + entity)


def quarantine_table(entity: str) -> str:
    return table_name("quarantine", CONFIG["quarantine_prefix"] + entity)


def sql_text(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def ensure_schema(spark: SparkSession, layer: str) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_name(CONFIG['catalog'])}.{quote_name(CONFIG['schemas'][layer])}")


def read_table(spark: SparkSession, name: str) -> DataFrame:
    return spark.table(name)


def write_table(spark: SparkSession, df: DataFrame, name: str, comment: str, mode: str = "overwrite") -> None:
    writer = df.write.format(CONFIG["table_format"]).mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(name)
    spark.sql(f"COMMENT ON TABLE {name} IS {sql_text(comment)}")


CACHED: Dict[str, DataFrame] = {}


def safe_cache(df: DataFrame, name: str) -> Tuple[DataFrame, int]:
    try:
        df = df.cache()
        rows = df.count()
        CACHED[name] = df
        LOG.info("Cached %s (%d rows)", name, rows)
        return df, rows
    except Exception as exc:
        LOG.warning("Cannot cache %s on this compute (%s); continuing without cache. "
                    "A classic job cluster is recommended.", name, str(exc)[:200])
        return df, df.count()


def safe_unpersist(name: str) -> None:
    df = CACHED.pop(name, None)
    if df is not None:
        df.unpersist()
        LOG.info("Unpersisted %s", name)


def unpersist_all() -> None:
    for name in list(CACHED):
        safe_unpersist(name)


def trimmed(column: str) -> Column:
    return F.trim(F.col(quote_name(column)))


def is_blank(column: str) -> Column:
    return F.coalesce(trimmed(column) == F.lit(""), F.lit(True))


def clean_text(column: str) -> Column:
    return F.when(~is_blank(column), trimmed(column))


def try_cast(column: str, sql_type: str) -> Column:
    return F.expr(f"try_cast(trim({quote_name(column)}) AS {sql_type})")


def parse_yymmdd(column: str) -> Column:
    six_chars = f"substring(trim({quote_name(column)}), 1, 6)"
    return F.expr(
        f"CAST(try_to_timestamp(concat('{CONFIG['century_prefix']}', {six_chars}), "
        f"'{CONFIG['date_format']}') AS DATE)"
    )


def birth_month_number(column: str) -> Column:
    return F.expr(f"try_cast(substring(trim({quote_name(column)}), 3, 2) AS INT)")


def decode_birth_date(column: str) -> Column:
    offset = CONFIG["mappings"]["female_month_offset"]
    c = quote_name(column)
    yy = f"substring(trim({c}), 1, 2)"
    dd = f"substring(trim({c}), 5, 2)"
    mm = f"try_cast(substring(trim({c}), 3, 2) AS INT)"
    female_text = f"concat({yy}, lpad(CAST({mm} - {offset} AS STRING), 2, '0'), {dd})"
    prefix, fmt = CONFIG["century_prefix"], CONFIG["date_format"]
    return F.expr(
        f"""CASE
              WHEN {mm} BETWEEN 1 AND 12
                THEN CAST(try_to_timestamp(concat('{prefix}', trim({c})), '{fmt}') AS DATE)
              WHEN {mm} BETWEEN {offset + 1} AND {offset + 12}
                THEN CAST(try_to_timestamp(concat('{prefix}', {female_text}), '{fmt}') AS DATE)
            END"""
    )


def date_key(date_column: Column) -> Column:
    return (F.year(date_column) * 10000 + F.month(date_column) * 100 + F.dayofmonth(date_column)).cast("int")


def translate(value: Column, mapping: Dict[str, str], value_if_blank: str = None) -> Column:
    lookup = F.create_map(*[F.lit(text) for pair in mapping.items() for text in pair])
    translated = F.element_at(lookup, value)
    if value_if_blank is None:
        return F.when(value.isNotNull(), translated)
    return F.when(value.isNull(), F.lit(value_if_blank)).otherwise(translated)


def safe_divide(numerator: Column, denominator: Column) -> Column:
    return numerator / F.when(denominator != 0, denominator)


def orphan_flag_name(column: str) -> str:
    return f"_orphan_{column}"


def check_is_present(entity: str, column: str) -> Column:
    return F.col(column).isNotNull()


def check_is_blank(entity: str, column: str) -> Column:
    return is_blank(column)


def check_duplicate_key(entity: str, column: str) -> Column:
    copies = F.count(F.lit(1)).over(Window.partitionBy(trimmed(column)))
    return ~is_blank(column) & (copies > 1)


def check_duplicate_content(entity: str, column: str) -> Column:
    other_columns = [F.col(quote_name(c)) for c in CONFIG["tables"][entity]["columns"] if c != column]
    lowest_key_first = [F.expr(f"try_cast(trim({quote_name(column)}) AS BIGINT)").asc_nulls_last(),
                        F.col(quote_name(column)).asc_nulls_last()]
    row_number = F.row_number().over(Window.partitionBy(*other_columns).orderBy(*lowest_key_first))
    return row_number > 1


def check_not_integer(entity: str, column: str) -> Column:
    return ~is_blank(column) & ~trimmed(column).rlike(CONFIG["patterns"]["integer"])


def check_not_decimal(entity: str, column: str) -> Column:
    return ~is_blank(column) & ~trimmed(column).rlike(CONFIG["patterns"]["decimal"])


def check_not_decimal_or_missing_token(entity: str, column: str) -> Column:
    is_decimal = trimmed(column).rlike(CONFIG["patterns"]["decimal"])
    is_token = trimmed(column) == F.lit(CONFIG["missing_token"])
    return ~is_blank(column) & ~(is_decimal | is_token)


def check_bad_yymmdd(entity: str, column: str) -> Column:
    wrong_shape = ~trimmed(column).rlike(CONFIG["patterns"]["yymmdd"])
    return ~is_blank(column) & (wrong_shape | parse_yymmdd(column).isNull())


def check_bad_yymmdd_with_time(entity: str, column: str) -> Column:
    wrong_shape = ~trimmed(column).rlike(CONFIG["patterns"]["yymmdd_with_time"])
    return ~is_blank(column) & (wrong_shape | parse_yymmdd(column).isNull())


def check_bad_birth_number(entity: str, column: str) -> Column:
    wrong_shape = ~trimmed(column).rlike(CONFIG["patterns"]["birth_number"])
    return ~is_blank(column) & (wrong_shape | decode_birth_date(column).isNull())


def check_not_allowed_value(entity: str, column: str) -> Column:
    allowed = CONFIG["allowed_values"][entity][column]
    return ~is_blank(column) & ~trimmed(column).isin(allowed)


def check_bad_bank_code(entity: str, column: str) -> Column:
    return ~is_blank(column) & ~trimmed(column).rlike(CONFIG["patterns"]["bank_code"])


def check_is_null(entity: str, column: str) -> Column:
    return F.col(column).isNull()


def check_outside_event_dates(entity: str, column: str) -> Column:
    return (F.col(column) < F.lit(CONFIG["event_date_min"])) | (F.col(column) > F.lit(CONFIG["event_date_max"]))


def check_outside_birth_dates(entity: str, column: str) -> Column:
    return (F.col(column) < F.lit(CONFIG["birth_date_min"])) | (F.col(column) > F.lit(CONFIG["reference_date"]))


def check_zero_or_negative(entity: str, column: str) -> Column:
    return F.col(column) <= 0


def check_negative(entity: str, column: str) -> Column:
    return F.col(column) < 0


def check_key_null_or_duplicate(entity: str, column: str) -> Column:
    copies = F.count(F.lit(1)).over(Window.partitionBy(F.col(column)))
    return F.col(column).isNull() | (copies > 1)


def check_orphan_key(entity: str, column: str) -> Column:
    return F.col(orphan_flag_name(column))


def check_not_exactly_one_owner(entity: str, column: str) -> Column:
    return F.col("_owner_count") != 1


def check_before_account_open(entity: str, column: str) -> Column:
    return F.col(column) < F.col("_account_open_date")


def check_loan_payment_mismatch(entity: str, column: str) -> Column:
    difference = F.abs(F.col("amount") - F.col("duration") * F.col("payments"))
    return difference > F.lit(CONFIG["loan_payment_tolerance"])


def check_holder_not_owner(entity: str, column: str) -> Column:
    return F.col("_holder_role") != F.lit(CONFIG["mappings"]["owner_role"])


def check_is_true(entity: str, column: str) -> Column:
    return F.col(column)


CHECKS = {
    "is_present": check_is_present,
    "is_blank": check_is_blank,
    "duplicate_key": check_duplicate_key,
    "duplicate_content": check_duplicate_content,
    "not_integer": check_not_integer,
    "not_decimal": check_not_decimal,
    "not_decimal_or_missing_token": check_not_decimal_or_missing_token,
    "bad_yymmdd": check_bad_yymmdd,
    "bad_yymmdd_with_time": check_bad_yymmdd_with_time,
    "bad_birth_number": check_bad_birth_number,
    "not_allowed_value": check_not_allowed_value,
    "bad_bank_code": check_bad_bank_code,
    "is_null": check_is_null,
    "outside_event_dates": check_outside_event_dates,
    "outside_birth_dates": check_outside_birth_dates,
    "zero_or_negative": check_zero_or_negative,
    "negative": check_negative,
    "key_null_or_duplicate": check_key_null_or_duplicate,
    "orphan_key": check_orphan_key,
    "not_exactly_one_owner": check_not_exactly_one_owner,
    "before_account_open": check_before_account_open,
    "loan_payment_mismatch": check_loan_payment_mismatch,
    "holder_not_owner": check_holder_not_owner,
    "is_true": check_is_true,
}


def rule_flag_name(rule: Dict) -> str:
    return f"_fails_{rule['rule']}"


def apply_rules(df: DataFrame, entity: str, rules: List[Dict]) -> DataFrame:
    rule_flags = []
    detail_texts = []
    for rule in rules:
        check = CHECKS[rule["check"]]
        message = CONFIG["rule_messages"][rule["rule"]]
        failures_per_column = []
        for column in rule["columns"]:
            fails = F.coalesce(check(entity, column), F.lit(False))
            failures_per_column.append(fails)
            if rule["severity"] == "CRITICAL":
                shown_value = F.coalesce(F.col(quote_name(column)).cast("string"), F.lit("NULL"))
                detail_texts.append(F.when(fails, F.concat(
                    F.lit(f"[{rule['rule']}] {column}='"), shown_value, F.lit(f"' {message}"))))

        rule_fails = failures_per_column[0]
        for other in failures_per_column[1:]:
            rule_fails = rule_fails | other
        rule_flags.append(rule_fails.alias(rule_flag_name(rule)))

    df = df.select("*", *rule_flags, F.concat_ws("; ", *detail_texts).alias("dq_error_details"))

    def failed_codes(severity: str) -> Column:
        codes = [F.when(F.col(rule_flag_name(r)), F.lit(r["rule"])) for r in rules if r["severity"] == severity]
        if not codes:
            return F.array().cast("array<string>")
        return F.array_compact(F.array(*codes))

    return (df.withColumn("dq_error_codes", failed_codes("CRITICAL"))
              .withColumn("dq_warning_codes", failed_codes("WARNING")))


def count_rule_failures(
    df: DataFrame, entity: str, stage: str, rules: List[Dict], total_rows: int, run: Dict
) -> List[Tuple]:
    sums = [F.sum(F.col(rule_flag_name(r)).cast("long")).alias(r["rule"]) for r in rules]
    counts = df.agg(*sums).collect()[0]

    log_rows = []
    for rule in rules:
        failed = int(counts[rule["rule"]] or 0)
        failed_pct = round(100.0 * failed / total_rows, 4) if total_rows else 0.0
        log_rows.append((run["run_id"], run["run_ts"], entity, stage, rule["rule"],
                         rule["severity"], failed, total_rows, failed_pct))
        level = logging.WARNING if failed > 0 and rule["severity"] == "CRITICAL" else logging.INFO
        LOG.log(level, "[%s] %-10s %-36s %-8s failed %d of %d",
                entity, stage, rule["rule"], rule["severity"], failed, total_rows)
    return log_rows


def check_table_contract(entity: str, df: DataFrame) -> None:
    technical = {CONFIG["corrupt_column"], CONFIG["source_file_column"], CONFIG["ingested_at_column"]}
    actual = {c for c in df.columns if c not in technical}
    expected = set(CONFIG["tables"][entity]["columns"])
    if actual != expected:
        raise ValueError(f"Table contract failed for {entity}: missing columns {sorted(expected - actual)}, "
                         f"unexpected columns {sorted(actual - expected)}")


def extract(spark: SparkSession, entity: str) -> Tuple[DataFrame, int]:
    df = read_table(spark, bronze_table(entity))
    check_table_contract(entity, df)
    raw_columns = [F.col(quote_name(c)) for c in CONFIG["tables"][entity]["columns"]]
    df = df.withColumn(CONFIG["raw_column"], F.struct(*raw_columns))
    df, rows = safe_cache(df, f"{entity}:bronze")
    LOG.info("[%s] extracted %d rows from %s", entity, rows, bronze_table(entity))
    return df, rows


def lineage_columns() -> List[str]:
    return [CONFIG["raw_column"], CONFIG["source_file_column"], CONFIG["ingested_at_column"]]


def transform_district(df: DataFrame) -> DataFrame:
    token = CONFIG["missing_token"]
    renamed = []
    for raw_name, (new_name, sql_type) in CONFIG["district_columns"].items():
        if sql_type == "STRING":
            renamed.append(clean_text(raw_name).alias(new_name))
        else:
            renamed.append(F.when(trimmed(raw_name) != F.lit(token), try_cast(raw_name, sql_type)).alias(new_name))
    districts = df.select(*renamed, *lineage_columns())

    region_medians = districts.groupBy("region").agg(
        F.expr("percentile(unemployment_rate_1995, 0.5)").alias("median_unemployment_1995"),
        F.expr("percentile(unemployment_rate_1996, 0.5)").alias("median_unemployment_1996"),
        F.expr("percentile(crimes_1995, 0.5)").alias("median_crimes_1995"),
        F.expr("percentile(crimes_1996, 0.5)").alias("median_crimes_1996"),
    )
    districts = districts.join(F.broadcast(region_medians), "region", "left")

    unemployment_1995 = F.coalesce(
        F.col("unemployment_rate_1995"),
        F.round(F.col("unemployment_rate_1996")
                * safe_divide(F.col("median_unemployment_1995"), F.col("median_unemployment_1996")),
                CONFIG["rate_decimals"]),
        F.round(F.col("median_unemployment_1995"), CONFIG["rate_decimals"]),
    )
    crimes_1995 = F.coalesce(
        F.col("crimes_1995"),
        F.round(F.col("crimes_1996") * safe_divide(F.col("median_crimes_1995"), F.col("median_crimes_1996"))).cast("int"),
        F.round(F.col("median_crimes_1995")).cast("int"),
    )

    def per_1000_inhabitants(crimes: Column) -> Column:
        return F.round(safe_divide(crimes * F.lit(1000.0), F.col("num_inhabitants")), CONFIG["per_1000_decimals"])

    return districts.select(
        "district_id", "district_name", "region", "num_inhabitants",
        "num_municipalities_lt_500", "num_municipalities_500_1999",
        "num_municipalities_2000_9999", "num_municipalities_gt_10000",
        "num_cities", "urban_ratio_pct", "avg_salary",
        unemployment_1995.alias("unemployment_rate_1995"),
        "unemployment_rate_1996", "entrepreneurs_per_1000",
        crimes_1995.alias("crimes_1995"),
        "crimes_1996",
        F.col("unemployment_rate_1995").isNull().alias("is_unemployment_1995_imputed"),
        F.col("crimes_1995").isNull().alias("is_crimes_1995_imputed"),
        per_1000_inhabitants(crimes_1995).alias("crimes_per_1000_1995"),
        per_1000_inhabitants(F.col("crimes_1996")).alias("crimes_per_1000_1996"),
        *lineage_columns(),
    )


def transform_account(df: DataFrame) -> DataFrame:
    open_date = parse_yymmdd("date")
    return df.select(
        try_cast("account_id", "INT").alias("account_id"),
        try_cast("district_id", "INT").alias("district_id"),
        translate(clean_text("frequency"), CONFIG["mappings"]["frequency"]).alias("statement_frequency"),
        open_date.alias("account_open_date"),
        date_key(open_date).alias("account_open_date_key"),
        *lineage_columns(),
    )


def transform_client(df: DataFrame) -> DataFrame:
    m = CONFIG["mappings"]
    birth_date = decode_birth_date("birth_number")
    gender = F.when(birth_month_number("birth_number") > m["female_month_offset"], F.lit(m["female"])) \
              .otherwise(F.lit(m["male"]))

    ref = F.lit(CONFIG["reference_date"])
    birthday_not_reached = (F.month(ref) < F.month(birth_date)) | (
        (F.month(ref) == F.month(birth_date)) & (F.dayofmonth(ref) < F.dayofmonth(birth_date)))
    age = (F.year(ref) - F.year(birth_date) - F.when(birthday_not_reached, 1).otherwise(0)).cast("int")

    return df.select(
        try_cast("client_id", "INT").alias("client_id"),
        clean_text("birth_number").alias("birth_number"),
        try_cast("district_id", "INT").alias("district_id"),
        gender.alias("gender"),
        birth_date.alias("birth_date"),
        age.alias("age_at_reference"),
        *lineage_columns(),
    )


def transform_disp(df: DataFrame) -> DataFrame:
    return df.select(
        try_cast("disp_id", "INT").alias("disp_id"),
        try_cast("client_id", "INT").alias("client_id"),
        try_cast("account_id", "INT").alias("account_id"),
        translate(clean_text("type"), CONFIG["mappings"]["disposition_role"]).alias("disposition_role"),
        *lineage_columns(),
    )


def transform_order(df: DataFrame) -> DataFrame:
    m = CONFIG["mappings"]
    return df.select(
        try_cast("order_id", "INT").alias("order_id"),
        try_cast("account_id", "INT").alias("account_id"),
        clean_text("bank_to").alias("bank_to"),
        try_cast("account_to", "BIGINT").alias("account_to"),
        try_cast("amount", CONFIG["money_type"]).alias("amount"),
        translate(clean_text("k_symbol"), m["k_symbol"], m["blank_k_symbol"]).alias("order_purpose"),
        *lineage_columns(),
    )


def transform_trans(df: DataFrame) -> DataFrame:
    m = CONFIG["mappings"]
    raw_type = clean_text("type")
    direction = translate(raw_type, m["trans_type"])
    operation = translate(clean_text("operation"), m["trans_operation"], m["blank_operation"])
    purpose = translate(clean_text("k_symbol"), m["k_symbol"], m["blank_k_symbol"])
    amount = try_cast("amount", CONFIG["money_type"])
    trans_date = parse_yymmdd("date")

    is_bank_internal = F.coalesce(purpose.isin(m["bank_internal_purposes"]), F.lit(False))
    channel = F.when(is_bank_internal, F.lit(m["bank_internal_channel"])) \
               .otherwise(translate(operation, m["operation_channel"]))
    signed_amount = F.when(direction == F.lit(m["debit"]), -amount).otherwise(amount)

    return df.select(
        try_cast("trans_id", "BIGINT").alias("trans_id"),
        try_cast("account_id", "INT").alias("account_id"),
        trans_date.alias("trans_date"),
        date_key(trans_date).alias("trans_date_key"),
        direction.alias("direction"),
        F.coalesce(raw_type.isin(m["recoded_trans_types"]), F.lit(False)).alias("is_type_recoded"),
        operation.alias("operation"),
        purpose.alias("trans_purpose"),
        channel.alias("channel"),
        (~is_bank_internal).alias("is_customer_initiated"),
        amount.alias("amount"),
        signed_amount.cast(CONFIG["money_type"]).alias("signed_amount"),
        try_cast("balance", CONFIG["money_type"]).alias("balance"),
        clean_text("bank").alias("counterparty_bank"),
        try_cast("account", "BIGINT").alias("counterparty_account"),
        *lineage_columns(),
    )


def transform_loan(df: DataFrame) -> DataFrame:
    m = CONFIG["mappings"]
    status = clean_text("status")
    loan_date = parse_yymmdd("date")
    return df.select(
        try_cast("loan_id", "INT").alias("loan_id"),
        try_cast("account_id", "INT").alias("account_id"),
        loan_date.alias("loan_date"),
        date_key(loan_date).alias("loan_date_key"),
        try_cast("amount", CONFIG["money_type"]).alias("amount"),
        try_cast("duration", "INT").alias("duration"),
        try_cast("payments", CONFIG["money_type"]).alias("payments"),
        status.alias("status_code"),
        translate(status, m["loan_status"]).alias("loan_status"),
        status.isin(m["finished_loan_codes"]).alias("is_loan_finished"),
        status.isin(m["default_loan_codes"]).alias("is_loan_default"),
        *lineage_columns(),
    )


def transform_card(df: DataFrame) -> DataFrame:
    issued = parse_yymmdd("issued")
    return df.select(
        try_cast("card_id", "INT").alias("card_id"),
        try_cast("disp_id", "INT").alias("disp_id"),
        clean_text("type").alias("card_type"),
        issued.alias("card_issued_date"),
        date_key(issued).alias("card_issued_date_key"),
        *lineage_columns(),
    )


TRANSFORMS = {
    "district": transform_district,
    "account": transform_account,
    "client": transform_client,
    "disp": transform_disp,
    "order": transform_order,
    "trans": transform_trans,
    "loan": transform_loan,
    "card": transform_card,
}


def add_orphan_flags(entity: str, df: DataFrame, validated: Dict[str, DataFrame]) -> DataFrame:
    for column, (parent, parent_column) in CONFIG["foreign_keys"].get(entity, {}).items():
        flag = orphan_flag_name(column)
        parent_keys = validated[parent].select(F.col(parent_column).alias(column)).distinct()
        orphan_keys = (df.select(column).distinct()
                         .join(F.broadcast(parent_keys), column, "left_anti")
                         .withColumn(flag, F.lit(True)))
        df = (df.join(F.broadcast(orphan_keys), column, "left")
                .withColumn(flag, F.coalesce(F.col(flag), F.col(column).isNull())))
    return df


def add_validation_helpers(entity: str, df: DataFrame, validated: Dict[str, DataFrame]) -> DataFrame:
    df = add_orphan_flags(entity, df, validated)
    owner = CONFIG["mappings"]["owner_role"]

    if entity == "disp":
        is_owner = F.when(F.col("disposition_role") == F.lit(owner), 1).otherwise(0)
        df = df.withColumn("_owner_count", F.sum(is_owner).over(Window.partitionBy("account_id")))

    if entity in ("trans", "loan"):
        open_dates = validated["account"].select("account_id", F.col("account_open_date").alias("_account_open_date"))
        df = df.join(F.broadcast(open_dates), "account_id", "left")

    if entity == "card":
        holders = validated["disp"].select("disp_id", F.col("account_id").alias("_card_account_id"),
                                           F.col("disposition_role").alias("_holder_role"))
        open_dates = validated["account"].select(F.col("account_id").alias("_card_account_id"),
                                                 F.col("account_open_date").alias("_account_open_date"))
        df = (df.join(F.broadcast(holders), "disp_id", "left")
                .join(F.broadcast(open_dates), "_card_account_id", "left"))
    return df


def to_quarantine_rows(failed: DataFrame, entity: str, stage: str, run: Dict) -> DataFrame:
    raw = CONFIG["raw_column"]
    return failed.select(
        *[F.col(f"{raw}.{quote_name(c)}").alias(c) for c in CONFIG["tables"][entity]["columns"]],
        F.lit(stage).alias("dq_stage"),
        F.col("dq_error_codes"),
        F.col("dq_error_details"),
        F.lit(bronze_table(entity).replace("`", "")).alias("source_table"),
        F.col(CONFIG["source_file_column"]),
        F.col(CONFIG["ingested_at_column"]),
        F.lit(run["run_id"]).alias("pipeline_run_id"),
        F.lit(run["run_ts"]).cast(TimestampType()).alias("quarantined_at"),
    )


DQ_LOG_SCHEMA = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("run_ts", TimestampType(), False),
    StructField("entity", StringType(), False),
    StructField("dq_stage", StringType(), False),
    StructField("rule_code", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("failed_rows", LongType(), False),
    StructField("total_rows", LongType(), False),
    StructField("failed_pct", DoubleType(), False),
])


def write_dq_log(spark: SparkSession, log_rows: List[Tuple]) -> None:
    df = spark.createDataFrame(log_rows, DQ_LOG_SCHEMA)
    write_table(
        spark, df, table_name("quarantine", CONFIG["dq_run_log_table"]),
        "Data-quality run log. Grain: one row per pipeline run x entity x DQ stage x rule "
        "(rules with zero failures included). Appended on every Silver run.",
        mode="append",
    )
    LOG.info("Appended %d rows to the DQ run log", len(log_rows))


def reconcile(results: List[Dict]) -> List[str]:
    problems = []
    lines = [f"{'entity':<10} {'bronze':>10} {'silver':>10} {'quarantine':>10} {'q_pct':>8}  status"]
    for r in results:
        balanced = r["bronze"] == r["silver"] + r["quarantine"]
        quarantine_pct = 100.0 * r["quarantine"] / r["bronze"] if r["bronze"] else 0.0
        if not balanced:
            problems.append(f"{r['entity']}: bronze {r['bronze']} != silver {r['silver']} + quarantine {r['quarantine']}")
        if quarantine_pct > CONFIG["max_quarantine_pct"]:
            LOG.warning("[%s] %.3f%% of rows quarantined (limit %.2f%%)",
                        r["entity"], quarantine_pct, CONFIG["max_quarantine_pct"])
        expected = CONFIG["expected_quarantine_rows"].get(r["entity"])
        if expected is not None and r["quarantine"] != expected:
            LOG.warning("[%s] %d rows quarantined, the assessment expected %d",
                        r["entity"], r["quarantine"], expected)
        lines.append(f"{r['entity']:<10} {r['bronze']:>10,} {r['silver']:>10,} {r['quarantine']:>10,} "
                     f"{quarantine_pct:>7.3f}%  {'OK' if balanced else 'MISMATCH'}")
    LOG.info("Silver reconciliation\n%s", "\n".join(lines))
    return problems


def process_entity(
    spark: SparkSession, entity: str, bronze_df: DataFrame, bronze_rows: int,
    validated: Dict[str, DataFrame], run: Dict, dq_log: List[Tuple],
) -> Dict:
    raw_columns = [quote_name(c) for c in CONFIG["tables"][entity]["columns"]]

    rules = CONFIG["structure_rules"][entity]
    checked_1, _ = safe_cache(apply_rules(bronze_df, entity, rules), f"{entity}:checkpoint1")
    dq_log.extend(count_rule_failures(checked_1, entity, "structure", rules, bronze_rows, run))
    failed_1 = checked_1.filter(F.size("dq_error_codes") > 0)
    passed_1 = checked_1.filter(F.size("dq_error_codes") == 0).select(*raw_columns, *lineage_columns())

    transformed = TRANSFORMS[entity](passed_1)
    silver_columns = [c for c in transformed.columns if c not in lineage_columns()]

    rules = CONFIG["validation_rules"][entity]
    with_helpers = add_validation_helpers(entity, transformed, validated)
    checked_2, rows_2 = safe_cache(apply_rules(with_helpers, entity, rules), f"{entity}:checkpoint2")
    dq_log.extend(count_rule_failures(checked_2, entity, "validation", rules, rows_2, run))
    failed_2 = checked_2.filter(F.size("dq_error_codes") > 0)
    passed_2 = checked_2.filter(F.size("dq_error_codes") == 0)

    silver_df = passed_2.select(
        *silver_columns,
        F.col(CONFIG["source_file_column"]),
        F.col(CONFIG["ingested_at_column"]),
        F.lit(run["run_ts"]).cast(TimestampType()).alias("_silver_processed_at"),
        F.lit(run["run_id"]).alias("pipeline_run_id"),
    )
    grain = CONFIG["tables"][entity]["grain"]
    write_table(spark, silver_df, silver_table(entity),
                f"Silver validated {entity}. Grain: {grain}. Typed, cleaned and decoded from bronze_{entity}; "
                f"rows failing a CRITICAL data-quality rule are in quarantine_data.quarantine_{entity}.")

    quarantine_df = (to_quarantine_rows(failed_1, entity, "structure", run)
                     .unionByName(to_quarantine_rows(failed_2, entity, "validation", run)))
    write_table(spark, quarantine_df, quarantine_table(entity),
                f"Quarantined {entity} rows. Grain: one row per bronze_{entity} row that failed a CRITICAL "
                "rule at the structure or validation checkpoint, in raw string form with dq_stage, "
                "dq_error_codes and dq_error_details.")

    silver_rows = read_table(spark, silver_table(entity)).count()
    quarantine_rows = read_table(spark, quarantine_table(entity)).count()
    LOG.info("[%s] saved: silver=%d, quarantine=%d (bronze=%d)", entity, silver_rows, quarantine_rows, bronze_rows)

    if entity in CONFIG["fk_parent_entities"]:
        validated[entity], _ = safe_cache(read_table(spark, silver_table(entity)), f"{entity}:validated")

    safe_unpersist(f"{entity}:checkpoint2")
    safe_unpersist(f"{entity}:checkpoint1")
    safe_unpersist(f"{entity}:bronze")
    return {"entity": entity, "bronze": bronze_rows, "silver": silver_rows, "quarantine": quarantine_rows}


def apply_spark_settings(spark: SparkSession) -> None:
    for key, value in CONFIG["spark_conf"].items():
        try:
            spark.conf.set(key, value)
            LOG.info("Spark setting %s = %s", key, value)
        except Exception as exc:
            LOG.warning("Could not set %s (%s)", key, str(exc)[:200])


def main() -> None:
    configure_logging()
    spark = SparkSession.builder.getOrCreate()
    apply_spark_settings(spark)
    run = {
        "run_id": str(uuid.uuid4()),
        "run_ts": spark.sql("SELECT current_timestamp() AS ts").collect()[0]["ts"],
    }
    LOG.info("Silver run started, pipeline_run_id=%s", run["run_id"])
    ensure_schema(spark, "silver")
    ensure_schema(spark, "quarantine")

    dq_log: List[Tuple] = []
    results: List[Dict] = []
    try:
        extracted = {entity: extract(spark, entity) for entity in CONFIG["processing_order"]}

        validated: Dict[str, DataFrame] = {}
        for entity in CONFIG["processing_order"]:
            bronze_df, bronze_rows = extracted[entity]
            results.append(process_entity(spark, entity, bronze_df, bronze_rows, validated, run, dq_log))
    finally:
        if dq_log:
            write_dq_log(spark, dq_log)
        unpersist_all()

    problems = reconcile(results)
    if problems:
        raise RuntimeError("Silver reconciliation failed: " + "; ".join(problems))
    LOG.info("Silver run finished, pipeline_run_id=%s", run["run_id"])


if __name__ == "__main__":
    main()
