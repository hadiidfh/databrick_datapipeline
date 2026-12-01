from __future__ import annotations

import logging
import sys
import uuid
from datetime import date
from typing import Dict, List, Tuple

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType

CONFIG: Dict = {
    "catalog": "berka_data_pipeline",
    "silver_schema": "silver_layer",
    "gold_schema": "gold_layer",
    "silver_prefix": "silver_validated_",
    "silver_entities": ["district", "account", "client", "disp", "card", "loan", "order", "trans"],
    "table_format": "delta",
    "fact_transaction_cluster_by": ["account_key", "date_key"],

    "reference_date": date(1999, 1, 1),
    "calendar_start": date(1993, 1, 1),
    "calendar_end": date(1998, 12, 31),
    "last_month": date(1998, 12, 1),
    "recent_start": date(1998, 1, 1),
    "recent_end": date(1998, 12, 31),
    "recent_months": 12,
    "recent_label": "1998",

    "age_bands": [(25, "<25"), (35, "25-34"), (45, "35-44"), (55, "45-54"), (65, "55-64")],
    "oldest_age_band": "65+",

    "codes": {
        "credit": "credit",
        "debit": "debit",
        "cash": "cash",
        "card": "card",
        "bank_transfer": "bank_transfer",
        "owner": "owner",
        "disponent": "disponent",
        "female": "F",
        "interest": "interest_credited",
        "pension": "pension",
        "household": "household_payment",
        "insurance": "insurance_payment",
        "loan_payment": "loan_payment",
        "sanction_interest": "sanction_interest",
        "running_in_debt": "running_in_debt",
    },

    "behaviour_category_by_purpose": {
        "pension": "income_pension",
        "household_payment": "household_bills",
        "insurance_payment": "insurance",
        "loan_payment": "loan_repayment",
        "interest_credited": "bank_interest",
        "statement_fee": "bank_fees",
        "sanction_interest": "bank_fees",
    },
    "behaviour_category_by_operation": {
        "cash_deposit": "income_other",
        "incoming_bank_transfer": "income_other",
        "cash_withdrawal": "cash_spending",
        "card_withdrawal": "card_spending",
        "outgoing_bank_transfer": "other_transfer_out",
    },
    "uncategorised_behaviour": "uncategorised",

    "rfm_buckets": 5,
    "segment_rules": {
        "at_risk_min_overdraft_months": 1,
        "at_risk_min_sanction_interest": 1,
        "high_value_balance_percentile": 0.8,
        "cash_reliant_min_cash_share": 0.60,
        "card_active_min_card_withdrawals_12m": 1,
        "low_engagement_percentile": 0.2,
        "percentile_accuracy": 10000,
    },

    "opportunity_rules": {
        "debit_card_min_cash_withdrawals_per_month": 4,
        "standing_order_min_months": 6,
        "overdraft_review_min_months": 2,
    },

    "money_type": "DECIMAL(18,2)",
    "share_decimals": 4,

    "unique_keys": {
        "dim_date": ["date_key"],
        "dim_district": ["district_key"],
        "dim_client": ["client_key"],
        "dim_account": ["account_key"],
        "dim_transaction_type": ["trans_type_key"],
        "bridge_account_client": ["account_key", "client_key"],
        "fact_transaction": ["trans_id"],
        "fact_loan": ["loan_id"],
        "fact_standing_order": ["order_id"],
        "fact_account_monthly": ["account_key", "year_month"],
        "mart_customer_360": ["account_key"],
        "mart_segment_summary": ["behaviour_segment", "region"],
        "mart_district_service": ["district_key"],
        "mart_product_opportunity": ["account_key", "opportunity"],
        "mart_monthly_activity": ["year_month", "region"],
    },
    "key_checks": [
        ("fact_transaction", "account_key", "dim_account", "account_key"),
        ("fact_transaction", "date_key", "dim_date", "date_key"),
        ("fact_transaction", "trans_type_key", "dim_transaction_type", "trans_type_key"),
        ("fact_transaction", "district_key", "dim_district", "district_key"),
        ("fact_loan", "account_key", "dim_account", "account_key"),
        ("fact_loan", "date_key", "dim_date", "date_key"),
        ("fact_loan", "district_key", "dim_district", "district_key"),
        ("fact_standing_order", "account_key", "dim_account", "account_key"),
        ("fact_standing_order", "district_key", "dim_district", "district_key"),
        ("fact_account_monthly", "account_key", "dim_account", "account_key"),
        ("fact_account_monthly", "month_date_key", "dim_date", "date_key"),
        ("fact_account_monthly", "district_key", "dim_district", "district_key"),
        ("dim_account", "district_key", "dim_district", "district_key"),
        ("dim_account", "open_date_key", "dim_date", "date_key"),
        ("dim_account", "owner_client_key", "dim_client", "client_key"),
        ("dim_client", "district_key", "dim_district", "district_key"),
        ("dim_client", "account_key", "dim_account", "account_key"),
        ("bridge_account_client", "account_key", "dim_account", "account_key"),
        ("bridge_account_client", "client_key", "dim_client", "client_key"),
        ("mart_customer_360", "account_key", "dim_account", "account_key"),
        ("mart_product_opportunity", "account_key", "dim_account", "account_key"),
        ("mart_district_service", "district_key", "dim_district", "district_key"),
    ],

    "table_comments": {
        "dim_date": "Calendar dimension. Grain: one row per calendar day, 1993-01-01 to 1998-12-31.",
        "dim_district": "District dimension with demographics. Grain: one row per district.",
        "dim_client": "Client dimension. Grain: one row per client (with the account of their disposition).",
        "dim_account": "Account dimension with product holdings. Grain: one row per account.",
        "dim_transaction_type": "Transaction-type junk dimension. Grain: one row per distinct "
                                "(direction, operation, trans_purpose) combination.",
        "bridge_account_client": "Bridge between accounts and clients. Grain: one row per disposition "
                                 "(owner or disponent). Use it when both holders of an account are needed.",
        "fact_transaction": "Transaction fact. Grain: one row per transaction.",
        "fact_loan": "Loan fact. Grain: one row per loan.",
        "fact_standing_order": "Standing-order fact. Grain: one row per standing (permanent) order.",
        "fact_account_monthly": "Monthly account activity. Grain: one row per account per calendar month, "
                                "from the account's first month to 1998-12 (months without activity included).",
        "mart_customer_360": "Customer 360 behaviour mart. Grain: one row per account, described through its owner.",
        "mart_segment_summary": "Segment summary for service planning. Grain: one row per behaviour_segment x region.",
        "mart_district_service": "District service-planning mart. Grain: one row per district.",
        "mart_product_opportunity": "Next-best-offer list. Grain: one row per account x opportunity "
                                    "(an account can have several).",
        "mart_monthly_activity": "Monthly activity trend. Grain: one row per year_month x region.",
    },

    "column_comments": {
        "account_key": "Account identifier (source account_id); joins to dim_account.",
        "client_key": "Client identifier (source client_id); joins to dim_client.",
        "district_key": "District identifier (source DISTRICT.A1); for account-level rows this is the account's district.",
        "date_key": "Event date as yyyyMMdd integer; joins to dim_date.",
        "trans_type_key": "xxhash64 of (direction, operation, trans_purpose); joins to dim_transaction_type.",
        "owner_client_key": "client_key of the account's single OWNER disposition.",
        "disposition_role": "Role of the client on the account: owner or disponent (authorised user).",
        "trans_id": "Transaction identifier (source trans_id).",
        "loan_id": "Loan identifier (source loan_id).",
        "order_id": "Standing order identifier (source order_id).",
        "year_month": "Calendar month as yyyy-MM.",
        "region": "Region (kraj) of the district.",
        "district_name": "District name.",
        "dim_date.date_key": "Calendar day as yyyyMMdd integer (primary key).",
        "date": "Calendar date.",
        "year": "Calendar year.",
        "quarter": "Calendar quarter (1-4).",
        "month": "Calendar month number (1-12).",
        "month_name": "English month name.",
        "day_of_month": "Day of the month (1-31).",
        "day_of_week": "ISO day of week: 1 = Monday ... 7 = Sunday.",
        "is_weekend": "TRUE on Saturday and Sunday.",
        "is_month_end": "TRUE on the last day of the month.",
        "dim_district.district_key": "District identifier (source DISTRICT.A1, primary key).",
        "num_inhabitants": "Number of inhabitants.",
        "num_municipalities_lt_500": "Municipalities with fewer than 500 inhabitants.",
        "num_municipalities_500_1999": "Municipalities with 500-1,999 inhabitants.",
        "num_municipalities_2000_9999": "Municipalities with 2,000-9,999 inhabitants.",
        "num_municipalities_gt_10000": "Municipalities with more than 10,000 inhabitants.",
        "num_cities": "Number of cities.",
        "urban_ratio_pct": "Share of urban inhabitants, percent (0-100).",
        "avg_salary": "Average monthly salary in the district, CZK.",
        "unemployment_rate_1995": "Unemployment rate 1995, percent; imputed where the source had '?'.",
        "unemployment_rate_1996": "Unemployment rate 1996, percent.",
        "entrepreneurs_per_1000": "Entrepreneurs per 1,000 inhabitants.",
        "crimes_1995": "Number of committed crimes in 1995; imputed where the source had '?'.",
        "crimes_1996": "Number of committed crimes in 1996.",
        "is_unemployment_1995_imputed": "TRUE when unemployment_rate_1995 was imputed in Silver.",
        "is_crimes_1995_imputed": "TRUE when crimes_1995 was imputed in Silver.",
        "crimes_per_1000_1995": "Crimes in 1995 per 1,000 inhabitants.",
        "crimes_per_1000_1996": "Crimes in 1996 per 1,000 inhabitants.",
        "unemployment_change_pp": "Unemployment rate 1996 minus 1995, percentage points.",
        "dim_client.client_key": "Client identifier (source client_id, primary key).",
        "gender": "M or F, decoded from birth_number.",
        "birth_date": "Date of birth decoded from birth_number.",
        "age_at_reference": "Age in whole years on the reference date 1999-01-01.",
        "age_band": "Age band: <25, 25-34, 35-44, 45-54, 55-64 or 65+.",
        "dim_client.district_key": "District where the client lives; joins to dim_district.",
        "dim_client.account_key": "Account of the client's disposition (owner first); joins to dim_account.",
        "dim_account.account_key": "Account identifier (source account_id, primary key).",
        "dim_account.district_key": "District of the account's branch; joins to dim_district.",
        "statement_frequency": "Statement frequency: monthly_statement, weekly_statement or statement_after_transaction.",
        "account_open_date": "Date the account was opened.",
        "open_date_key": "Account open date as yyyyMMdd; joins to dim_date.",
        "tenure_months": "Whole months from account opening to the reference date 1999-01-01.",
        "is_joint_account": "TRUE when the account also has a disponent (a second, authorised client).",
        "has_card": "TRUE when a credit card is issued on the account.",
        "card_type": "Card type: classic, junior or gold; NULL when the account has no card.",
        "card_issued_date": "Card issue date; NULL when the account has no card.",
        "has_loan": "TRUE when the account has a loan.",
        "num_standing_orders": "Number of standing (permanent) orders on the account.",
        "dim_transaction_type.trans_type_key": "xxhash64 of (direction, operation, trans_purpose) (primary key).",
        "direction": "credit (money in) or debit (money out).",
        "operation": "How the money moved: cash_deposit, cash_withdrawal, card_withdrawal, "
                     "incoming_bank_transfer, outgoing_bank_transfer or interest_credited.",
        "trans_purpose": "Why the money moved (k_symbol in English), not_specified when blank.",
        "channel": "cash, card, bank_transfer, or bank_internal for interest and fees.",
        "is_customer_initiated": "FALSE for interest and fees posted by the bank, TRUE otherwise.",
        "behaviour_category": "What the transaction says about the customer, e.g. income_pension, "
                              "household_bills, cash_spending, card_spending, bank_fees.",
        "fact_transaction.date_key": "Transaction date as yyyyMMdd; joins to dim_date.",
        "fact_transaction.amount": "Transaction amount in CZK (never negative).",
        "signed_amount": "+amount for credits, -amount for debits, CZK.",
        "balance_after": "Account balance after the transaction, CZK (negative = overdraft).",
        "is_overdraft": "TRUE when balance_after is below 0.",
        "counterparty_bank": "Two-letter code of the partner bank; NULL for cash, interest and fees.",
        "has_external_counterparty": "TRUE when the transaction has a partner bank.",
        "is_type_recoded": "TRUE when the source type was the undocumented VYBER, normalised to debit.",
        "fact_loan.date_key": "Loan grant date as yyyyMMdd; joins to dim_date.",
        "fact_loan.amount": "Loan amount, CZK.",
        "duration_months": "Loan duration in months.",
        "monthly_payment": "Monthly loan payment, CZK.",
        "status_code": "Source loan status code A, B, C or D.",
        "loan_status": "finished_paid, finished_unpaid, running_ok or running_in_debt; NULL when no loan.",
        "is_loan_finished": "TRUE when the loan contract is finished (status A or B).",
        "is_loan_default": "TRUE when the loan is in default (status B or D).",
        "order_purpose": "Purpose of the standing order (k_symbol in English), not_specified when blank.",
        "fact_standing_order.amount": "Amount of each standing-order payment, CZK.",
        "bank_to": "Two-letter code of the recipient bank.",
        "month_date_key": "First day of the month as yyyyMMdd; joins to dim_date.",
        "n_trans": "Number of transactions in the month.",
        "n_customer_initiated": "Transactions started by the customer (interest and fees excluded).",
        "n_income_credit_trans": "Credits other than interest in the month (income events).",
        "fact_account_monthly.total_credit": "Sum of credits in the month, CZK.",
        "fact_account_monthly.total_debit": "Sum of debits in the month, CZK.",
        "net_flow": "total_credit minus total_debit, CZK.",
        "month_end_balance": "Balance after the month's last transaction (by date, then trans_id); "
                             "carried forward from earlier months when there was no transaction.",
        "fact_account_monthly.min_balance": "Lowest balance after any transaction in the month; "
                                            "the carried month-end balance when there was no transaction.",
        "fact_account_monthly.avg_balance": "Average balance after the month's transactions; "
                                            "the carried month-end balance when there was no transaction.",
        "n_overdraft_trans": "Transactions in the month that left the balance below 0.",
        "cash_withdrawal_amount": "Debits through the cash channel in the month (bank fees excluded), CZK.",
        "cash_withdrawal_count": "Number of debits through the cash channel in the month.",
        "card_withdrawal_amount": "Card withdrawals in the month, CZK.",
        "card_withdrawal_count": "Number of card withdrawals in the month.",
        "outgoing_transfer_amount": "Outgoing bank transfers in the month, CZK.",
        "outgoing_transfer_count": "Number of outgoing bank transfers in the month.",
        "pension_amount": "Pension received in the month, CZK.",
        "household_amount": "Household (SIPO) payments in the month, CZK.",
        "insurance_amount": "Insurance payments in the month, CZK.",
        "loan_repayment_amount": "Loan repayments in the month, CZK.",
        "sanction_interest_amount": "Sanction interest charged for a negative balance in the month, CZK.",
        "owner_gender": "Gender of the account owner (M or F).",
        "owner_age": "Age of the account owner on 1999-01-01, whole years.",
        "owner_age_band": "Age band of the account owner.",
        "district_avg_salary": "Average monthly salary in the account's district, CZK.",
        "standing_order_monthly_total": "Sum of the account's standing-order amounts, CZK (0 when none).",
        "standing_order_purposes": "Sorted list of distinct standing-order purposes (empty when none).",
        "avg_monthly_trans": "Average number of transactions per month over the account's months.",
        "avg_monthly_credit": "Average monthly credits, CZK.",
        "avg_monthly_debit": "Average monthly debits, CZK.",
        "mart_customer_360.avg_balance": "Average month-end balance over the account's months, CZK.",
        "balance_volatility": "Standard deviation of the month-end balance, CZK.",
        "mart_customer_360.min_balance": "Lowest balance after any transaction (full history), CZK.",
        "months_with_overdraft": "Number of months with at least one transaction leaving a negative balance.",
        "sanction_interest_count": "Number of sanction-interest postings (charged for a negative balance).",
        "trans_count_12m": "Transactions in the last 12 months (1998-01 to 1998-12).",
        "customer_initiated_count_12m": "Customer-initiated transactions in the last 12 months.",
        "credit_12m": "Credits in the last 12 months, CZK.",
        "debit_12m": "Debits in the last 12 months, CZK.",
        "cash_share": "Share (0-1) of customer debit amount made in cash (full history).",
        "card_share": "Share (0-1) of customer debit amount made by card (full history).",
        "transfer_share": "Share (0-1) of customer debit amount made by bank transfer (full history).",
        "receives_pension": "TRUE when the account ever received a pension credit.",
        "regular_income_ratio": "Share (0-1) of active months with at least one credit other than interest.",
        "days_since_last_customer_transaction": "Days from the last customer-initiated transaction to 1999-01-01.",
        "recency_score": "RFM recency score 1-5 (5 = most recent).",
        "frequency_score": "RFM frequency score 1-5 (5 = most customer transactions in the last 12 months).",
        "monetary_score": "RFM monetary score 1-5 (5 = highest credit + debit turnover in the last 12 months).",
        "rfm_segment": "Combined RFM code, e.g. R5F4M3.",
        "behaviour_segment": "First matching segment: at_risk, pensioner, high_value, cash_reliant, "
                             "card_active, low_engagement or standard.",
        "mart_customer_360.is_loan_default": "TRUE when the account's loan is in default (FALSE when no loan).",
        "n_accounts": "Number of accounts.",
        "mart_segment_summary.n_clients": "Distinct clients (owners and disponents) of those accounts, via the bridge.",
        "avg_owner_age": "Average age of the account owners.",
        "pct_female": "Percent (0-100) of accounts whose owner is female.",
        "mart_segment_summary.avg_balance": "Mean of the accounts' average month-end balance, CZK.",
        "mart_segment_summary.avg_monthly_trans": "Mean of the accounts' average monthly transaction count.",
        "avg_cash_share": "Mean of the accounts' cash_share.",
        "card_penetration": "Share (0-1) of accounts with a card.",
        "loan_penetration": "Share (0-1) of accounts with a loan.",
        "loan_default_rate": "Share (0-1) of accounts with a loan whose loan is in default; NULL when no loans.",
        "avg_tenure_months": "Average account tenure in months.",
        "mart_district_service.district_key": "District identifier (primary key); joins to dim_district.",
        "mart_district_service.n_accounts": "Accounts whose branch is in the district.",
        "mart_district_service.n_clients": "Clients living in the district.",
        "accounts_per_1000_inhabitants": "Accounts per 1,000 inhabitants of the district.",
        "mart_district_service.avg_balance": "Mean of the district's accounts' average month-end balance, CZK.",
        "avg_balance_to_salary_ratio": "Average account balance divided by the district's average monthly salary.",
        "opportunity": "Suggested action: offer_debit_card, offer_standing_order, offer_overdraft_review, "
                       "offer_savings_product or proactive_collections_contact.",
        "reason": "Plain-language reason the account qualifies.",
        "supporting_metric": "The number behind the reason (e.g. cash withdrawals per month, months overdrawn).",
        "active_accounts": "Accounts with at least one customer-initiated transaction in the month.",
        "new_accounts": "Accounts opened in the month.",
        "mart_monthly_activity.total_credit": "Sum of credits in the month and region, CZK.",
        "mart_monthly_activity.total_debit": "Sum of debits in the month and region, CZK.",
        "avg_month_end_balance": "Average month-end balance of the region's accounts, CZK.",
        "mart_monthly_activity.cash_share": "Share (0-1) of customer debit amount made in cash in the month.",
        "mart_monthly_activity.card_share": "Share (0-1) of customer debit amount made by card in the month.",
        "overdraft_accounts": "Accounts with at least one transaction leaving a negative balance in the month.",
    },

    "logger_name": "berka.gold",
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


def silver_table(entity: str) -> str:
    parts = (CONFIG["catalog"], CONFIG["silver_schema"], CONFIG["silver_prefix"] + entity)
    return ".".join(quote_name(p) for p in parts)


def gold_table(table: str) -> str:
    return ".".join(quote_name(p) for p in (CONFIG["catalog"], CONFIG["gold_schema"], table))


def sql_text(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def ensure_schema(spark: SparkSession) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_name(CONFIG['catalog'])}.{quote_name(CONFIG['gold_schema'])}")


def read_table(spark: SparkSession, name: str) -> DataFrame:
    return spark.table(name)


def write_table(spark: SparkSession, df: DataFrame, name: str, comment: str, cluster_by: List[str] = None) -> None:
    writer = df.write.format(CONFIG["table_format"]).mode("overwrite").option("overwriteSchema", "true")
    cluster_after_write = False
    if cluster_by:
        if hasattr(writer, "clusterBy"):
            writer = writer.clusterBy(*cluster_by)
        else:
            cluster_after_write = True
    writer.saveAsTable(name)
    if cluster_after_write:
        spark.sql(f"ALTER TABLE {name} CLUSTER BY ({', '.join(quote_name(c) for c in cluster_by)})")
    spark.sql(f"COMMENT ON TABLE {name} IS {sql_text(comment)}")


def column_comment(table: str, column: str) -> str:
    comments = CONFIG["column_comments"]
    return comments.get(f"{table}.{column}") or comments.get(column)


def save_gold_table(spark: SparkSession, df: DataFrame, table: str, cluster_by: List[str] = None) -> None:
    missing = [c for c in df.columns if not column_comment(table, c)]
    if missing:
        raise ValueError(f"{table}: add a comment in CONFIG['column_comments'] for {missing}")
    documented = df.select(*[F.col(quote_name(c)).alias(c, metadata={"comment": column_comment(table, c)})
                             for c in df.columns])
    write_table(spark, documented, gold_table(table), CONFIG["table_comments"][table], cluster_by)
    LOG.info("Wrote %-28s %10d rows", table, read_table(spark, gold_table(table)).count())


CACHED: Dict[str, DataFrame] = {}


def safe_cache(df: DataFrame, name: str) -> Tuple[DataFrame, int]:
    try:
        df = df.cache()
        rows = df.count()
        CACHED[name] = df
        LOG.info("Cached %s (%d rows)", name, rows)
        return df, rows
    except Exception as exc:
        LOG.warning("Cannot cache %s on this compute (%s); continuing without cache.", name, str(exc)[:200])
        return df, df.count()


def unpersist_all() -> None:
    for name in list(CACHED):
        CACHED.pop(name).unpersist()
        LOG.info("Unpersisted %s", name)


def date_key(date_column: Column) -> Column:
    return (F.year(date_column) * 10000 + F.month(date_column) * 100 + F.dayofmonth(date_column)).cast("int")


def lookup(value: Column, mapping: Dict[str, str]) -> Column:
    pairs = F.create_map(*[F.lit(text) for pair in mapping.items() for text in pair])
    return F.element_at(pairs, value)


def safe_divide(numerator: Column, denominator: Column) -> Column:
    return numerator / F.when(denominator != 0, denominator)


def count_where(condition: Column) -> Column:
    return F.sum(F.when(condition, 1).otherwise(0))


def amount_where(condition: Column, column: str = "amount") -> Column:
    return F.sum(F.when(condition, F.col(column)).otherwise(F.lit(0)))


def money(column: Column) -> Column:
    return F.round(column, 2).cast(CONFIG["money_type"])


def share(column: Column) -> Column:
    return F.round(column.cast("double"), CONFIG["share_decimals"])


def trans_type_key() -> Column:
    return F.xxhash64(F.col("direction"), F.col("operation"), F.col("trans_purpose"))


def age_band(age: Column) -> Column:
    bands = CONFIG["age_bands"]
    band = F.when(age < bands[0][0], F.lit(bands[0][1]))
    for upper_limit, label in bands[1:]:
        band = band.when(age < upper_limit, F.lit(label))
    band = band.otherwise(F.lit(CONFIG["oldest_age_band"]))
    return F.when(age.isNotNull(), band)


def load_silver(spark: SparkSession) -> Dict[str, DataFrame]:
    silver = {}
    for entity in CONFIG["silver_entities"]:
        silver[entity] = read_table(spark, silver_table(entity))
        LOG.info("Read %-30s %10d rows", CONFIG["silver_prefix"] + entity, silver[entity].count())
    return silver


def build_dim_date(spark: SparkSession) -> DataFrame:
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(CONFIG["calendar_start"]), F.lit(CONFIG["calendar_end"]))).alias("date"))
    day_of_week = ((F.dayofweek("date") + 5) % 7) + 1
    return days.select(
        date_key(F.col("date")).alias("date_key"),
        F.col("date"),
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.dayofmonth("date").alias("day_of_month"),
        day_of_week.alias("day_of_week"),
        (day_of_week >= 6).alias("is_weekend"),
        (F.col("date") == F.last_day("date")).alias("is_month_end"),
    )


def build_dim_district(district: DataFrame) -> DataFrame:
    return district.select(
        F.col("district_id").alias("district_key"),
        "district_name", "region", "num_inhabitants",
        "num_municipalities_lt_500", "num_municipalities_500_1999",
        "num_municipalities_2000_9999", "num_municipalities_gt_10000",
        "num_cities", "urban_ratio_pct", "avg_salary",
        "unemployment_rate_1995", "unemployment_rate_1996",
        "entrepreneurs_per_1000", "crimes_1995", "crimes_1996",
        "is_unemployment_1995_imputed", "is_crimes_1995_imputed",
        "crimes_per_1000_1995", "crimes_per_1000_1996",
        F.round(F.col("unemployment_rate_1996") - F.col("unemployment_rate_1995"), 2).alias("unemployment_change_pp"),
    )


def build_account_holders(disp: DataFrame) -> DataFrame:
    c = CONFIG["codes"]
    role = F.col("disposition_role")
    return disp.groupBy("account_id").agg(
        F.max(F.when(role == c["owner"], F.col("client_id"))).alias("owner_client_key"),
        (F.max(F.when(role == c["disponent"], 1).otherwise(0)) == 1).alias("is_joint_account"),
    )


def build_card_per_account(card: DataFrame, disp: DataFrame) -> DataFrame:
    cards = card.join(disp.select("disp_id", "account_id"), "disp_id", "inner")
    newest_first = Window.partitionBy("account_id").orderBy(F.col("card_issued_date").desc(), F.col("card_id").desc())
    return (cards.withColumn("_rank", F.row_number().over(newest_first))
                 .filter(F.col("_rank") == 1)
                 .select("account_id", "card_type", "card_issued_date"))


def build_loan_per_account(loan: DataFrame) -> DataFrame:
    newest_first = Window.partitionBy("account_id").orderBy(F.col("loan_date").desc(), F.col("loan_id").desc())
    return (loan.withColumn("_rank", F.row_number().over(newest_first))
                .filter(F.col("_rank") == 1)
                .select("account_id", "loan_id", "loan_status", "is_loan_default",
                        F.col("amount").alias("loan_amount")))


def build_standing_orders_per_account(orders: DataFrame) -> DataFrame:
    c = CONFIG["codes"]
    purpose = F.col("order_purpose")
    return orders.groupBy("account_id").agg(
        F.count("*").cast("int").alias("num_standing_orders"),
        money(F.sum("amount")).alias("standing_order_monthly_total"),
        F.array_sort(F.collect_set("order_purpose")).alias("standing_order_purposes"),
        (F.max(F.when(purpose == c["household"], 1).otherwise(0)) == 1).alias("has_household_standing_order"),
        (F.max(F.when(purpose == c["insurance"], 1).otherwise(0)) == 1).alias("has_insurance_standing_order"),
    )


def build_dim_account(account: DataFrame, holders: DataFrame, cards: DataFrame,
                      loans: DataFrame, orders: DataFrame) -> DataFrame:
    ref = F.lit(CONFIG["reference_date"])
    joined = (account
              .join(holders, "account_id", "left")
              .join(cards, "account_id", "left")
              .join(loans.select("account_id", "loan_id"), "account_id", "left")
              .join(orders.select("account_id", "num_standing_orders"), "account_id", "left"))
    return joined.select(
        F.col("account_id").alias("account_key"),
        F.col("district_id").alias("district_key"),
        "statement_frequency",
        "account_open_date",
        F.col("account_open_date_key").alias("open_date_key"),
        F.floor(F.months_between(ref, F.col("account_open_date"))).cast("int").alias("tenure_months"),
        "owner_client_key",
        F.coalesce(F.col("is_joint_account"), F.lit(False)).alias("is_joint_account"),
        F.col("card_type").isNotNull().alias("has_card"),
        "card_type",
        "card_issued_date",
        F.col("loan_id").isNotNull().alias("has_loan"),
        F.coalesce(F.col("num_standing_orders"), F.lit(0)).alias("num_standing_orders"),
    )


def build_dim_client(client: DataFrame, disp: DataFrame) -> DataFrame:
    c = CONFIG["codes"]
    owner_first = Window.partitionBy("client_id").orderBy(
        F.when(F.col("disposition_role") == c["owner"], 0).otherwise(1), F.col("disp_id"))
    one_disposition = (disp.withColumn("_rank", F.row_number().over(owner_first))
                           .filter(F.col("_rank") == 1)
                           .select("client_id", "account_id", "disposition_role"))
    joined = client.join(one_disposition, "client_id", "left")
    return joined.select(
        F.col("client_id").alias("client_key"),
        "gender",
        "birth_date",
        "age_at_reference",
        age_band(F.col("age_at_reference")).alias("age_band"),
        F.col("district_id").alias("district_key"),
        F.col("account_id").alias("account_key"),
        "disposition_role",
    )


def build_dim_transaction_type(trans: DataFrame) -> DataFrame:
    combos = trans.select("direction", "operation", "trans_purpose", "channel", "is_customer_initiated").distinct()
    category = F.coalesce(
        lookup(F.col("trans_purpose"), CONFIG["behaviour_category_by_purpose"]),
        lookup(F.col("operation"), CONFIG["behaviour_category_by_operation"]),
        F.lit(CONFIG["uncategorised_behaviour"]),
    )
    return combos.select(
        trans_type_key().alias("trans_type_key"),
        "direction", "operation", "trans_purpose", "channel", "is_customer_initiated",
        category.alias("behaviour_category"),
    )


def build_bridge_account_client(disp: DataFrame) -> DataFrame:
    return disp.select(
        F.col("account_id").alias("account_key"),
        F.col("client_id").alias("client_key"),
        "disposition_role",
    )


def account_districts(account: DataFrame) -> DataFrame:
    return F.broadcast(account.select("account_id", F.col("district_id").alias("district_key")))


def build_fact_transaction(trans: DataFrame, account: DataFrame) -> DataFrame:
    t = trans.join(account_districts(account), "account_id", "left")
    return t.select(
        "trans_id",
        F.col("account_id").alias("account_key"),
        F.col("trans_date_key").alias("date_key"),
        trans_type_key().alias("trans_type_key"),
        "district_key",
        "amount",
        "signed_amount",
        F.col("balance").alias("balance_after"),
        (F.col("balance") < 0).alias("is_overdraft"),
        "counterparty_bank",
        F.col("counterparty_bank").isNotNull().alias("has_external_counterparty"),
        "is_type_recoded",
    )


def build_fact_loan(loan: DataFrame, account: DataFrame) -> DataFrame:
    return loan.join(account_districts(account), "account_id", "left").select(
        "loan_id",
        F.col("account_id").alias("account_key"),
        F.col("loan_date_key").alias("date_key"),
        "district_key",
        "amount",
        F.col("duration").alias("duration_months"),
        F.col("payments").alias("monthly_payment"),
        "status_code", "loan_status", "is_loan_finished", "is_loan_default",
    )


def build_fact_standing_order(orders: DataFrame, account: DataFrame) -> DataFrame:
    return orders.join(account_districts(account), "account_id", "left").select(
        "order_id",
        F.col("account_id").alias("account_key"),
        "district_key", "order_purpose", "amount", "bank_to",
    )


def summarise_transactions_by_month(trans: DataFrame) -> DataFrame:
    c = CONFIG["codes"]
    is_credit = F.col("direction") == c["credit"]
    is_debit = F.col("direction") == c["debit"]
    channel = F.col("channel")
    purpose = F.col("trans_purpose")
    return (trans.withColumn("month_start", F.trunc("trans_date", "month"))
            .groupBy("account_id", "month_start")
            .agg(
                F.count("*").alias("n_trans"),
                count_where(F.col("is_customer_initiated")).alias("n_customer_initiated"),
                count_where(is_credit & (purpose != c["interest"])).alias("n_income_credit_trans"),
                amount_where(is_credit).alias("total_credit"),
                amount_where(is_debit).alias("total_debit"),
                F.max_by("balance", F.struct("trans_date", "trans_id")).alias("month_end_balance"),
                F.min("balance").alias("min_balance"),
                F.avg("balance").alias("avg_balance"),
                count_where(F.col("balance") < 0).alias("n_overdraft_trans"),
                amount_where(is_debit & (channel == c["cash"])).alias("cash_withdrawal_amount"),
                count_where(is_debit & (channel == c["cash"])).alias("cash_withdrawal_count"),
                amount_where(is_debit & (channel == c["card"])).alias("card_withdrawal_amount"),
                count_where(is_debit & (channel == c["card"])).alias("card_withdrawal_count"),
                amount_where(is_debit & (channel == c["bank_transfer"])).alias("outgoing_transfer_amount"),
                count_where(is_debit & (channel == c["bank_transfer"])).alias("outgoing_transfer_count"),
                amount_where(purpose == c["pension"]).alias("pension_amount"),
                amount_where(purpose == c["household"]).alias("household_amount"),
                amount_where(purpose == c["insurance"]).alias("insurance_amount"),
                amount_where(purpose == c["loan_payment"]).alias("loan_repayment_amount"),
                amount_where(purpose == c["sanction_interest"]).alias("sanction_interest_amount"),
            ))


def build_fact_account_monthly(account: DataFrame, monthly: DataFrame) -> DataFrame:
    first_activity = monthly.groupBy("account_id").agg(F.min("month_start").alias("first_trans_month"))
    open_month = F.trunc("account_open_date", "month")
    start_month = F.least(open_month, F.coalesce(F.col("first_trans_month"), open_month))
    every_month = F.sequence(start_month, F.lit(CONFIG["last_month"]), F.expr("INTERVAL 1 MONTH"))
    spine = (account.join(first_activity, "account_id", "left")
                    .select("account_id", "district_id", F.explode(every_month).alias("month_start")))

    m = spine.join(monthly, ["account_id", "month_start"], "left")

    up_to_this_month = (Window.partitionBy("account_id").orderBy("month_start")
                        .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    carried_balance = F.last("month_end_balance", ignorenulls=True).over(up_to_this_month)

    def count_or_zero(name: str) -> Column:
        return F.coalesce(F.col(name), F.lit(0)).cast("int").alias(name)

    def money_or_zero(name: str) -> Column:
        return money(F.coalesce(F.col(name), F.lit(0))).alias(name)

    return m.select(
        F.col("account_id").alias("account_key"),
        F.col("district_id").alias("district_key"),
        F.date_format("month_start", "yyyy-MM").alias("year_month"),
        date_key(F.col("month_start")).alias("month_date_key"),
        count_or_zero("n_trans"),
        count_or_zero("n_customer_initiated"),
        count_or_zero("n_income_credit_trans"),
        money_or_zero("total_credit"),
        money_or_zero("total_debit"),
        money(F.coalesce(F.col("total_credit"), F.lit(0)) - F.coalesce(F.col("total_debit"), F.lit(0))).alias("net_flow"),
        money(carried_balance).alias("month_end_balance"),
        money(F.coalesce(F.col("min_balance"), carried_balance)).alias("min_balance"),
        money(F.coalesce(F.col("avg_balance"), carried_balance)).alias("avg_balance"),
        count_or_zero("n_overdraft_trans"),
        money_or_zero("cash_withdrawal_amount"),
        count_or_zero("cash_withdrawal_count"),
        money_or_zero("card_withdrawal_amount"),
        count_or_zero("card_withdrawal_count"),
        money_or_zero("outgoing_transfer_amount"),
        count_or_zero("outgoing_transfer_count"),
        money_or_zero("pension_amount"),
        money_or_zero("household_amount"),
        money_or_zero("insurance_amount"),
        money_or_zero("loan_repayment_amount"),
        money_or_zero("sanction_interest_amount"),
    )


def summarise_transactions_by_account(trans: DataFrame) -> DataFrame:
    c = CONFIG["codes"]
    is_credit = F.col("direction") == c["credit"]
    is_debit = F.col("direction") == c["debit"]
    channel = F.col("channel")
    purpose = F.col("trans_purpose")
    customer = F.col("is_customer_initiated")
    in_last_12m = F.col("trans_date").between(F.lit(CONFIG["recent_start"]), F.lit(CONFIG["recent_end"]))
    month_of_trans = F.trunc("trans_date", "month")
    by_transfer = is_debit & (channel == c["bank_transfer"])
    return trans.groupBy("account_id").agg(
        F.max(F.when(customer, F.col("trans_date"))).alias("last_customer_trans_date"),
        F.min("balance").alias("min_balance"),
        count_where(purpose == c["sanction_interest"]).alias("sanction_interest_count"),
        (F.max(F.when(purpose == c["pension"], 1).otherwise(0)) == 1).alias("receives_pension"),
        amount_where(is_debit & (channel == c["cash"])).alias("cash_debit_amount"),
        amount_where(is_debit & (channel == c["card"])).alias("card_debit_amount"),
        amount_where(by_transfer).alias("transfer_debit_amount"),
        count_where(in_last_12m).alias("trans_count_12m"),
        count_where(in_last_12m & customer).alias("customer_initiated_count_12m"),
        amount_where(in_last_12m & is_credit).alias("credit_12m"),
        amount_where(in_last_12m & is_debit).alias("debit_12m"),
        count_where(in_last_12m & is_debit & (channel == c["cash"])).alias("cash_withdrawal_count_12m"),
        count_where(in_last_12m & is_debit & (channel == c["card"])).alias("card_withdrawal_count_12m"),
        F.countDistinct(F.when(in_last_12m & by_transfer & (purpose == c["household"]), month_of_trans))
         .alias("household_transfer_months_12m"),
        F.countDistinct(F.when(in_last_12m & by_transfer & (purpose == c["insurance"]), month_of_trans))
         .alias("insurance_transfer_months_12m"),
    )


def summarise_months_by_account(fact_monthly: DataFrame) -> DataFrame:
    active = F.col("n_customer_initiated") > 0
    return fact_monthly.groupBy("account_key").agg(
        F.round(F.avg("n_trans"), 2).alias("avg_monthly_trans"),
        money(F.avg("total_credit")).alias("avg_monthly_credit"),
        money(F.avg("total_debit")).alias("avg_monthly_debit"),
        money(F.avg("month_end_balance")).alias("avg_balance"),
        F.round(F.stddev("month_end_balance"), 2).alias("balance_volatility"),
        count_where(F.col("n_overdraft_trans") > 0).cast("int").alias("months_with_overdraft"),
        count_where(active).alias("_active_months"),
        count_where(active & (F.col("n_income_credit_trans") > 0)).alias("_income_months"),
    )


def build_customer_features(
    dim_account: DataFrame, dim_client: DataFrame, dim_district: DataFrame, loans: DataFrame,
    orders: DataFrame, trans_by_account: DataFrame, months_by_account: DataFrame,
) -> DataFrame:
    owners = dim_client.select(
        F.col("client_key").alias("owner_client_key"),
        F.col("gender").alias("owner_gender"),
        F.col("age_at_reference").alias("owner_age"),
        F.col("age_band").alias("owner_age_band"))
    districts = dim_district.select(
        "district_key", "district_name", "region",
        F.col("avg_salary").alias("district_avg_salary"), "urban_ratio_pct", "unemployment_rate_1996")
    loan_info = loans.select(F.col("account_id").alias("account_key"), "loan_status", "is_loan_default", "loan_amount")
    order_info = orders.select(
        F.col("account_id").alias("account_key"), "standing_order_monthly_total", "standing_order_purposes",
        "has_household_standing_order", "has_insurance_standing_order")
    trans_info = trans_by_account.withColumnRenamed("account_id", "account_key")

    f = (dim_account
         .join(owners, "owner_client_key", "left")
         .join(F.broadcast(districts), "district_key", "left")
         .join(loan_info, "account_key", "left")
         .join(order_info, "account_key", "left")
         .join(trans_info, "account_key", "left")
         .join(months_by_account, "account_key", "left"))

    for name in ["sanction_interest_count", "trans_count_12m", "customer_initiated_count_12m",
                 "cash_withdrawal_count_12m", "card_withdrawal_count_12m", "months_with_overdraft",
                 "household_transfer_months_12m", "insurance_transfer_months_12m"]:
        f = f.withColumn(name, F.coalesce(F.col(name), F.lit(0)).cast("int"))
    for name in ["credit_12m", "debit_12m", "cash_debit_amount", "card_debit_amount", "transfer_debit_amount"]:
        f = f.withColumn(name, money(F.coalesce(F.col(name), F.lit(0))))
    for name in ["receives_pension", "is_loan_default", "has_household_standing_order", "has_insurance_standing_order"]:
        f = f.withColumn(name, F.coalesce(F.col(name), F.lit(False)))

    customer_debits = F.col("cash_debit_amount") + F.col("card_debit_amount") + F.col("transfer_debit_amount")
    ref = F.lit(CONFIG["reference_date"])
    return (f
            .withColumn("standing_order_monthly_total",
                        F.coalesce(F.col("standing_order_monthly_total"), F.lit(0)).cast(CONFIG["money_type"]))
            .withColumn("standing_order_purposes",
                        F.coalesce(F.col("standing_order_purposes"), F.array().cast("array<string>")))
            .withColumn("cash_share", share(safe_divide(F.col("cash_debit_amount"), customer_debits)))
            .withColumn("card_share", share(safe_divide(F.col("card_debit_amount"), customer_debits)))
            .withColumn("transfer_share", share(safe_divide(F.col("transfer_debit_amount"), customer_debits)))
            .withColumn("regular_income_ratio", share(safe_divide(F.col("_income_months"), F.col("_active_months"))))
            .withColumn("days_since_last_customer_transaction", F.datediff(ref, F.col("last_customer_trans_date")))
            .withColumn("_turnover_12m", F.col("credit_12m") + F.col("debit_12m")))


def add_rfm_scores(features: DataFrame) -> DataFrame:
    n = CONFIG["rfm_buckets"]
    recency_order = Window.orderBy(F.col("days_since_last_customer_transaction").desc_nulls_first(), "account_key")
    frequency_order = Window.orderBy(F.col("customer_initiated_count_12m").asc_nulls_first(), "account_key")
    monetary_order = Window.orderBy(F.col("_turnover_12m").asc_nulls_first(), "account_key")
    scored = (features
              .withColumn("recency_score", F.ntile(n).over(recency_order))
              .withColumn("frequency_score", F.ntile(n).over(frequency_order))
              .withColumn("monetary_score", F.ntile(n).over(monetary_order)))
    return scored.withColumn("rfm_segment", F.concat(
        F.lit("R"), F.col("recency_score").cast("string"),
        F.lit("F"), F.col("frequency_score").cast("string"),
        F.lit("M"), F.col("monetary_score").cast("string")))


def add_behaviour_segment(features: DataFrame) -> DataFrame:
    rules = CONFIG["segment_rules"]
    accuracy = rules["percentile_accuracy"]
    thresholds = features.agg(
        F.percentile_approx(F.col("avg_balance").cast("double"),
                            rules["high_value_balance_percentile"], accuracy).alias("high_value_min_balance"),
        F.percentile_approx(F.col("customer_initiated_count_12m").cast("double"),
                            rules["low_engagement_percentile"], accuracy).alias("low_engagement_limit"),
    ).collect()[0]
    LOG.info("Segment thresholds: high_value avg_balance >= %s, low_engagement customer trans 12m < %s",
             thresholds["high_value_min_balance"], thresholds["low_engagement_limit"])

    segment = (
        F.when(F.col("is_loan_default")
               | (F.col("sanction_interest_count") >= rules["at_risk_min_sanction_interest"])
               | (F.col("months_with_overdraft") >= rules["at_risk_min_overdraft_months"]), F.lit("at_risk"))
        .when(F.col("receives_pension"), F.lit("pensioner"))
        .when(F.col("avg_balance") >= F.lit(thresholds["high_value_min_balance"]), F.lit("high_value"))
        .when(F.col("cash_share") >= F.lit(rules["cash_reliant_min_cash_share"]), F.lit("cash_reliant"))
        .when(F.col("has_card")
              & (F.col("card_withdrawal_count_12m") >= rules["card_active_min_card_withdrawals_12m"]),
              F.lit("card_active"))
        .when(F.col("customer_initiated_count_12m") < F.lit(thresholds["low_engagement_limit"]),
              F.lit("low_engagement"))
        .otherwise(F.lit("standard"))
    )
    return features.withColumn("behaviour_segment", segment)


def build_mart_customer_360(features: DataFrame) -> DataFrame:
    return features.select(
        "account_key", "owner_client_key", "owner_gender", "owner_age", "owner_age_band",
        "is_joint_account", "statement_frequency", "tenure_months", "district_key",
        "district_name", "region", "district_avg_salary", "urban_ratio_pct", "unemployment_rate_1996",
        "has_card", "card_type", "has_loan", "loan_status", "is_loan_default",
        "num_standing_orders", "standing_order_monthly_total", "standing_order_purposes",
        "avg_monthly_trans", "avg_monthly_credit", "avg_monthly_debit", "avg_balance",
        "balance_volatility", "min_balance", "months_with_overdraft", "sanction_interest_count",
        "trans_count_12m", "customer_initiated_count_12m", "credit_12m", "debit_12m",
        "cash_share", "card_share", "transfer_share", "receives_pension", "regular_income_ratio",
        "days_since_last_customer_transaction",
        "recency_score", "frequency_score", "monetary_score", "rfm_segment", "behaviour_segment",
    )


def build_mart_segment_summary(features: DataFrame, bridge: DataFrame) -> DataFrame:
    group = ["behaviour_segment", "region"]
    female = CONFIG["codes"]["female"]
    clients = (features.select("account_key", *group)
               .join(bridge.select("account_key", "client_key"), "account_key")
               .groupBy(*group).agg(F.countDistinct("client_key").cast("int").alias("n_clients")))
    accounts = features.groupBy(*group).agg(
        F.count("*").cast("int").alias("n_accounts"),
        F.round(F.avg("owner_age"), 1).alias("avg_owner_age"),
        F.round(100.0 * F.avg(F.when(F.col("owner_gender") == female, 1.0).otherwise(0.0)), 2).alias("pct_female"),
        money(F.avg("avg_balance")).alias("avg_balance"),
        F.round(F.avg("avg_monthly_trans"), 2).alias("avg_monthly_trans"),
        share(F.avg("cash_share")).alias("avg_cash_share"),
        share(F.avg(F.col("has_card").cast("double"))).alias("card_penetration"),
        share(F.avg(F.col("has_loan").cast("double"))).alias("loan_penetration"),
        share(safe_divide(F.sum(F.col("is_loan_default").cast("int")),
                          F.sum(F.col("has_loan").cast("int")))).alias("loan_default_rate"),
        F.round(F.avg("tenure_months"), 1).alias("avg_tenure_months"),
    )
    return accounts.join(clients, group, "left").select(
        "behaviour_segment", "region", "n_accounts", "n_clients", "avg_owner_age", "pct_female",
        "avg_balance", "avg_monthly_trans", "avg_cash_share", "card_penetration",
        "loan_penetration", "loan_default_rate", "avg_tenure_months")


def build_mart_district_service(features: DataFrame, dim_client: DataFrame, dim_district: DataFrame) -> DataFrame:
    per_district = features.groupBy("district_key").agg(
        F.count("*").cast("int").alias("n_accounts"),
        money(F.avg("avg_balance")).alias("avg_balance"),
        share(F.avg(F.col("has_card").cast("double"))).alias("card_penetration"),
        share(F.avg(F.col("has_loan").cast("double"))).alias("loan_penetration"),
        share(safe_divide(F.sum(F.col("is_loan_default").cast("int")),
                          F.sum(F.col("has_loan").cast("int")))).alias("loan_default_rate"),
        share(F.avg("cash_share")).alias("avg_cash_share"),
    )
    clients = dim_client.groupBy("district_key").agg(F.count("*").cast("int").alias("n_clients"))
    d = dim_district.join(per_district, "district_key", "left").join(clients, "district_key", "left")
    n_accounts = F.coalesce(F.col("n_accounts"), F.lit(0))
    return d.select(
        "district_key", "district_name", "region",
        n_accounts.alias("n_accounts"),
        F.coalesce(F.col("n_clients"), F.lit(0)).alias("n_clients"),
        F.round(safe_divide(n_accounts * 1000.0, F.col("num_inhabitants")), 3).alias("accounts_per_1000_inhabitants"),
        "avg_balance",
        F.round(safe_divide(F.col("avg_balance").cast("double"), F.col("avg_salary")), 4)
         .alias("avg_balance_to_salary_ratio"),
        "card_penetration", "loan_penetration", "loan_default_rate", "avg_cash_share",
        "urban_ratio_pct", "unemployment_rate_1996", "crimes_per_1000_1996",
    )


def build_mart_product_opportunity(features: DataFrame) -> DataFrame:
    r = CONFIG["opportunity_rules"]
    months = CONFIG["recent_months"]
    label = CONFIG["recent_label"]
    columns = ["account_key", "opportunity", "reason", "supporting_metric"]

    cash_per_month = F.col("cash_withdrawal_count_12m") / F.lit(float(months))
    debit_card = features.filter(~F.col("has_card")
                                 & (cash_per_month >= r["debit_card_min_cash_withdrawals_per_month"])).select(
        "account_key",
        F.lit("offer_debit_card").alias("opportunity"),
        F.format_string(f"No card, but %.1f cash withdrawals per month on average in {label}", cash_per_month)
         .alias("reason"),
        F.round(cash_per_month, 2).alias("supporting_metric"))

    household_due = ((F.col("household_transfer_months_12m") >= r["standing_order_min_months"])
                     & ~F.col("has_household_standing_order"))
    insurance_due = ((F.col("insurance_transfer_months_12m") >= r["standing_order_min_months"])
                     & ~F.col("has_insurance_standing_order"))
    standing_order = features.filter(household_due | insurance_due).select(
        "account_key",
        F.lit("offer_standing_order").alias("opportunity"),
        F.concat_ws("; ",
                    F.when(household_due, F.format_string(
                        f"Household bills paid by manual transfer in %d of the last {months} months "
                        "without a standing order", F.col("household_transfer_months_12m"))),
                    F.when(insurance_due, F.format_string(
                        f"Insurance paid by manual transfer in %d of the last {months} months "
                        "without a standing order", F.col("insurance_transfer_months_12m")))).alias("reason"),
        F.greatest(F.when(household_due, F.col("household_transfer_months_12m")),
                   F.when(insurance_due, F.col("insurance_transfer_months_12m"))).cast("double")
         .alias("supporting_metric"))

    overdraft = features.filter((F.col("months_with_overdraft") >= r["overdraft_review_min_months"])
                                & ~F.col("is_loan_default")).select(
        "account_key",
        F.lit("offer_overdraft_review").alias("opportunity"),
        F.format_string("Overdrawn in %d months, no loan default", F.col("months_with_overdraft")).alias("reason"),
        F.col("months_with_overdraft").cast("double").alias("supporting_metric"))

    savings = features.filter((F.col("behaviour_segment") == "high_value") & ~F.col("has_loan")).select(
        "account_key",
        F.lit("offer_savings_product").alias("opportunity"),
        F.format_string("High-value customer (average month-end balance %.2f CZK) with no loan",
                        F.col("avg_balance").cast("double")).alias("reason"),
        F.col("avg_balance").cast("double").alias("supporting_metric"))

    collections = features.filter(F.col("loan_status") == CONFIG["codes"]["running_in_debt"]).select(
        "account_key",
        F.lit("proactive_collections_contact").alias("opportunity"),
        F.format_string("Running loan in debt (loan amount %.2f CZK)", F.col("loan_amount").cast("double"))
         .alias("reason"),
        F.col("loan_amount").cast("double").alias("supporting_metric"))

    result = debit_card.select(*columns)
    for other in (standing_order, overdraft, savings, collections):
        result = result.unionByName(other.select(*columns))
    return result


def build_mart_monthly_activity(fact_monthly: DataFrame, dim_account: DataFrame, dim_district: DataFrame) -> DataFrame:
    accounts = dim_account.select("account_key", F.date_format("account_open_date", "yyyy-MM").alias("_open_month"))
    regions = F.broadcast(dim_district.select("district_key", "region"))
    m = fact_monthly.join(accounts, "account_key", "left").join(regions, "district_key", "left")
    customer_debits = F.col("cash_withdrawal_amount") + F.col("card_withdrawal_amount") + F.col("outgoing_transfer_amount")
    return m.groupBy("year_month", "region").agg(
        count_where(F.col("n_customer_initiated") > 0).cast("int").alias("active_accounts"),
        count_where(F.col("year_month") == F.col("_open_month")).cast("int").alias("new_accounts"),
        money(F.sum("total_credit")).alias("total_credit"),
        money(F.sum("total_debit")).alias("total_debit"),
        money(F.avg("month_end_balance")).alias("avg_month_end_balance"),
        share(safe_divide(F.sum("cash_withdrawal_amount"), F.sum(customer_debits))).alias("cash_share"),
        share(safe_divide(F.sum("card_withdrawal_amount"), F.sum(customer_debits))).alias("card_share"),
        count_where(F.col("n_overdraft_trans") > 0).cast("int").alias("overdraft_accounts"),
    )


def run_gold_checks(spark: SparkSession, silver: Dict[str, DataFrame]) -> List[str]:
    problems: List[str] = []
    c = CONFIG["codes"]

    def gold(table: str) -> DataFrame:
        return read_table(spark, gold_table(table))

    s = silver["trans"].agg(F.count("*").alias("rows"), F.sum("amount").alias("amount")).collect()[0]
    f = gold("fact_transaction").agg(F.count("*").alias("rows"), F.sum("amount").alias("amount")).collect()[0]
    LOG.info("Check 1: silver trans rows=%d amount=%s | fact_transaction rows=%d amount=%s",
             s["rows"], s["amount"], f["rows"], f["amount"])
    if s["rows"] != f["rows"] or s["amount"] != f["amount"]:
        problems.append("fact_transaction row count or amount total differs from silver_validated_trans")

    directions = F.broadcast(gold("dim_transaction_type").select("trans_type_key", "direction"))
    by_fact = (gold("fact_transaction").join(directions, "trans_type_key")
               .agg(amount_where(F.col("direction") == c["credit"]).alias("credit"),
                    amount_where(F.col("direction") == c["debit"]).alias("debit")).collect()[0])
    by_month = gold("fact_account_monthly").agg(F.sum("total_credit").alias("credit"),
                                                F.sum("total_debit").alias("debit")).collect()[0]
    LOG.info("Check 2: credit fact=%s monthly=%s | debit fact=%s monthly=%s",
             by_fact["credit"], by_month["credit"], by_fact["debit"], by_month["debit"])
    if by_fact["credit"] != by_month["credit"] or by_fact["debit"] != by_month["debit"]:
        problems.append("fact_account_monthly credit/debit totals differ from fact_transaction")

    accounts = silver["account"].count()
    c360 = gold("mart_customer_360")
    rows_360 = c360.count()
    no_segment = c360.filter(F.col("behaviour_segment").isNull()).count()
    LOG.info("Check 3: accounts=%d, mart_customer_360 rows=%d, without segment=%d", accounts, rows_360, no_segment)
    if rows_360 != accounts or no_segment > 0:
        problems.append(f"mart_customer_360 has {rows_360} rows for {accounts} accounts, {no_segment} without segment")

    for table, keys in CONFIG["unique_keys"].items():
        duplicates = gold(table).groupBy(*keys).count().filter(F.col("count") > 1).count()
        if duplicates > 0:
            problems.append(f"{table}: {duplicates} duplicated key value(s) on {keys}")
    LOG.info("Check 4: key uniqueness checked on %d tables", len(CONFIG["unique_keys"]))

    for table, column, dimension, dimension_key in CONFIG["key_checks"]:
        known = gold(dimension).select(F.col(dimension_key).alias(column))
        missing = gold(table).select(column).join(known, column, "left_anti").count()
        if missing > 0:
            problems.append(f"{table}.{column}: {missing} value(s) not found in {dimension}.{dimension_key}")
    LOG.info("Check 5: %d key relationships checked", len(CONFIG["key_checks"]))

    latest_allowed = CONFIG["calendar_end"]
    for table in CONFIG["table_comments"]:
        df = gold(table)
        date_columns = [field.name for field in df.schema.fields if isinstance(field.dataType, DateType)]
        for column in date_columns:
            latest = df.agg(F.max(column)).collect()[0][0]
            if latest is not None and latest > latest_allowed:
                problems.append(f"{table}.{column}: latest date {latest} is after {latest_allowed}")
    LOG.info("Check 6: no Gold date after %s", latest_allowed)

    uncategorised = gold("dim_transaction_type").filter(
        F.col("behaviour_category") == CONFIG["uncategorised_behaviour"]).count()
    if uncategorised:
        LOG.warning("%d transaction type(s) have no behaviour_category mapping", uncategorised)

    for row in c360.groupBy("behaviour_segment").count().orderBy("behaviour_segment").collect():
        LOG.info("Segment %-16s %6d accounts", row["behaviour_segment"], row["count"])
    for row in gold("mart_product_opportunity").groupBy("opportunity").count().orderBy("opportunity").collect():
        LOG.info("Opportunity %-30s %6d accounts", row["opportunity"], row["count"])
    return problems


def main() -> None:
    configure_logging()
    spark = SparkSession.builder.getOrCreate()
    run_id = str(uuid.uuid4())
    LOG.info("Gold run started, pipeline_run_id=%s", run_id)
    ensure_schema(spark)

    try:
        silver = load_silver(spark)

        holders = build_account_holders(silver["disp"])
        cards = build_card_per_account(silver["card"], silver["disp"])
        loans = build_loan_per_account(silver["loan"])
        orders = build_standing_orders_per_account(silver["order"])

        dim_date = build_dim_date(spark)
        dim_district = build_dim_district(silver["district"])
        dim_account = build_dim_account(silver["account"], holders, cards, loans, orders)
        dim_client = build_dim_client(silver["client"], silver["disp"])
        dim_transaction_type = build_dim_transaction_type(silver["trans"])
        bridge = build_bridge_account_client(silver["disp"])

        save_gold_table(spark, dim_date, "dim_date")
        save_gold_table(spark, dim_district, "dim_district")
        save_gold_table(spark, dim_account, "dim_account")
        save_gold_table(spark, dim_client, "dim_client")
        save_gold_table(spark, dim_transaction_type, "dim_transaction_type")
        save_gold_table(spark, bridge, "bridge_account_client")

        save_gold_table(spark, build_fact_transaction(silver["trans"], silver["account"]), "fact_transaction",
                        cluster_by=CONFIG["fact_transaction_cluster_by"])
        save_gold_table(spark, build_fact_loan(silver["loan"], silver["account"]), "fact_loan")
        save_gold_table(spark, build_fact_standing_order(silver["order"], silver["account"]), "fact_standing_order")

        monthly = summarise_transactions_by_month(silver["trans"])
        fact_monthly, _ = safe_cache(build_fact_account_monthly(silver["account"], monthly), "fact_account_monthly")
        save_gold_table(spark, fact_monthly, "fact_account_monthly")

        trans_by_account, _ = safe_cache(summarise_transactions_by_account(silver["trans"]), "trans_by_account")
        months_by_account = summarise_months_by_account(fact_monthly)
        features = build_customer_features(dim_account, dim_client, dim_district, loans, orders,
                                           trans_by_account, months_by_account)
        features = add_behaviour_segment(add_rfm_scores(features))
        features, _ = safe_cache(features, "customer_features")

        save_gold_table(spark, build_mart_customer_360(features), "mart_customer_360")
        save_gold_table(spark, build_mart_segment_summary(features, bridge), "mart_segment_summary")
        save_gold_table(spark, build_mart_district_service(features, dim_client, dim_district), "mart_district_service")
        save_gold_table(spark, build_mart_product_opportunity(features), "mart_product_opportunity")
        save_gold_table(spark, build_mart_monthly_activity(fact_monthly, dim_account, dim_district),
                        "mart_monthly_activity")

        problems = run_gold_checks(spark, silver)
    finally:
        unpersist_all()

    if problems:
        raise RuntimeError("Gold checks failed: " + "; ".join(problems))
    LOG.info("Gold run finished, pipeline_run_id=%s - all checks passed", run_id)


if __name__ == "__main__":
    main()

