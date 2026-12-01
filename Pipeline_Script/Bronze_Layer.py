from __future__ import annotations

import logging
import sys
import uuid
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CONFIG: Dict = {
    "catalog": "berka_data_pipeline",
    "bronze_schema": "bronze_layer",
    "volume_path": "/Volumes/berka_data_pipeline/bronze_layer/data_source",
    "table_format": "delta",
    "table_prefix": "bronze_",

    "source_files": {
        "account": "account.csv",
        "client": "client.csv",
        "disp": "disp.csv",
        "order": "order.csv",
        "trans": "trans.csv",
        "loan": "loan.csv",
        "card": "card.csv",
        "district": "district.csv",
    },

    "expected_row_counts": {
        "account": 4500,
        "client": 5369,
        "disp": 5369,
        "order": 6471,
        "trans": 1056320,
        "loan": 682,
        "card": 892,
        "district": 77,
    },

    "delimiter_candidates": [";", ","],
    "delimiter_overrides": {},

    "utf8_bom": "﻿",
    "header_quote_char": '"',

    "corrupt_record_column": "_corrupt_record",
    "source_file_column": "_source_file",
    "ingested_at_column": "_ingested_at",

    "csv_options": {
        "header": "true",
        "inferSchema": "false",
        "mode": "PERMISSIVE",
        "quote": '"',
        "escape": '"',
        "ignoreLeadingWhiteSpace": "false",
        "ignoreTrailingWhiteSpace": "false",
        "nullValue": "__berka_bronze_null_token_never_present__",
    },

    "logger_name": "berka.bronze",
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


def full_table_name(table: str) -> str:
    return ".".join(quote_name(part) for part in (CONFIG["catalog"], CONFIG["bronze_schema"], table))


def sql_text(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def get_dbutils(spark: SparkSession):
    try:
        from pyspark.dbutils import DBUtils

        return DBUtils(spark)
    except ImportError:
        try:
            import IPython

            return IPython.get_ipython().user_ns["dbutils"]
        except Exception as exc:
            raise RuntimeError("dbutils is not available; run this script on Databricks") from exc


def list_volume_files(spark: SparkSession, volume_path: str) -> List[Tuple[str, str]]:
    entries = get_dbutils(spark).fs.ls(volume_path)
    files = [(entry.name, entry.path) for entry in entries if not entry.name.endswith("/")]
    LOG.info("Volume %s contains %d file(s): %s",
             volume_path, len(files), ", ".join(sorted(name for name, _ in files)))
    return files


def name_without_extension(file_name: str) -> str:
    return file_name.rsplit(".", 1)[0].lower()


def match_source_files(files: List[Tuple[str, str]]) -> Dict[str, Tuple[str, str]]:
    files_by_stem: Dict[str, List[Tuple[str, str]]] = {}
    for name, path in files:
        files_by_stem.setdefault(name_without_extension(name), []).append((name, path))

    matched: Dict[str, Tuple[str, str]] = {}
    problems: List[str] = []
    for entity, expected_name in CONFIG["source_files"].items():
        candidates = files_by_stem.get(name_without_extension(expected_name), [])
        if len(candidates) == 0:
            problems.append(f"missing {expected_name}")
        elif len(candidates) > 1:
            problems.append(f"more than one file matches {expected_name}: {[c[0] for c in candidates]}")
        else:
            matched[entity] = candidates[0]

    expected_stems = {name_without_extension(n) for n in CONFIG["source_files"].values()}
    for name, _ in files:
        if name_without_extension(name) not in expected_stems:
            LOG.warning("Ignoring unexpected file in the Volume: %s", name)

    if problems:
        raise FileNotFoundError("Source file check failed: " + "; ".join(problems))
    return matched


def read_header_line(spark: SparkSession, path: str) -> str:
    first_rows = spark.read.text(path).limit(1).collect()
    if not first_rows or first_rows[0][0] is None:
        raise ValueError(f"File is empty, no header line: {path}")
    header = first_rows[0][0]
    if header.startswith(CONFIG["utf8_bom"]):
        header = header[len(CONFIG["utf8_bom"]):]
    return header.rstrip("\r\n")


def detect_delimiter(entity: str, header: str) -> str:
    if entity in CONFIG["delimiter_overrides"]:
        return CONFIG["delimiter_overrides"][entity]

    best_delimiter = CONFIG["delimiter_candidates"][0]
    best_count = -1
    for candidate in CONFIG["delimiter_candidates"]:
        count = header.count(candidate)
        if count > best_count:
            best_delimiter, best_count = candidate, count
    if best_count == 0:
        raise ValueError(f"No known delimiter in the header of {entity}: {header!r}")
    return best_delimiter


def parse_header(header: str, delimiter: str) -> List[str]:
    quote = CONFIG["header_quote_char"]
    names = []
    for part in header.split(delimiter):
        if len(part) >= 2 and part.startswith(quote) and part.endswith(quote):
            part = part[1:-1]
        names.append(part)

    if "" in names or len(set(names)) != len(names):
        raise ValueError(f"Header has blank or duplicate column names: {names}")
    technical = {CONFIG["corrupt_record_column"], CONFIG["source_file_column"], CONFIG["ingested_at_column"]}
    if technical.intersection(names):
        raise ValueError(f"Header uses a reserved technical column name: {sorted(technical.intersection(names))}")
    return names


def build_string_schema(column_names: List[str]) -> StructType:
    fields = [StructField(name, StringType(), True) for name in column_names]
    fields.append(StructField(CONFIG["corrupt_record_column"], StringType(), True))
    return StructType(fields)


def read_source_csv(
    spark: SparkSession, path: str, delimiter: str, schema: StructType, ingested_at
) -> DataFrame:
    reader = spark.read.format("csv").schema(schema)
    for option_name, option_value in CONFIG["csv_options"].items():
        reader = reader.option(option_name, option_value)
    raw = (
        reader.option("sep", delimiter)
        .option("columnNameOfCorruptRecord", CONFIG["corrupt_record_column"])
        .load(path)
    )

    source_columns = [f.name for f in schema.fields if f.name != CONFIG["corrupt_record_column"]]
    return raw.select(
        *[F.col(quote_name(c)) for c in source_columns],
        F.col("_metadata.file_path").alias(CONFIG["source_file_column"]),
        F.lit(ingested_at).alias(CONFIG["ingested_at_column"]),
        F.col(CONFIG["corrupt_record_column"]),
    )


def ensure_schema(spark: SparkSession) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_name(CONFIG['catalog'])}.{quote_name(CONFIG['bronze_schema'])}")
    LOG.info("Schema ready: %s.%s", CONFIG["catalog"], CONFIG["bronze_schema"])


def read_table(spark: SparkSession, name: str) -> DataFrame:
    return spark.table(name)


def write_table(spark: SparkSession, df: DataFrame, name: str, comment: str) -> None:
    (
        df.write.format(CONFIG["table_format"])
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(name)
    )
    spark.sql(f"COMMENT ON TABLE {name} IS {sql_text(comment)}")


def ingest_one_file(spark: SparkSession, entity: str, file_name: str, path: str, ingested_at) -> Dict:
    header = read_header_line(spark, path)
    delimiter = detect_delimiter(entity, header)
    columns = parse_header(header, delimiter)
    schema = build_string_schema(columns)

    df = read_source_csv(spark, path, delimiter, schema, ingested_at)
    rows_read = df.count()
    LOG.info("[%s] read %s: delimiter=%r, columns=%d, rows=%d", entity, path, delimiter, len(columns), rows_read)

    table = full_table_name(CONFIG["table_prefix"] + entity)
    comment = (
        f"Bronze raw copy of {file_name} (delimiter '{delimiter}'). "
        "Grain: one row per data line of the source file. All source columns are "
        "unmodified STRING values; technical columns: _source_file (lineage), "
        "_ingested_at (run timestamp), _corrupt_record (malformed line, else NULL)."
    )
    write_table(spark, df, table, comment)

    written = read_table(spark, table)
    rows_written = written.count()
    if rows_written != rows_read:
        raise RuntimeError(f"[{entity}] write check failed: read {rows_read} rows but the table has {rows_written}")
    corrupt_rows = written.filter(F.col(CONFIG["corrupt_record_column"]).isNotNull()).count()

    status = "OK"
    expected_rows = CONFIG["expected_row_counts"].get(entity)
    if expected_rows is not None and rows_written != expected_rows:
        status = "WARN_ROW_COUNT"
        LOG.warning("[%s] %d rows, but the assessment expected %d (loaded anyway)",
                    entity, rows_written, expected_rows)
    if corrupt_rows > 0:
        status = "WARN_CORRUPT_ROWS" if status == "OK" else status + "+CORRUPT"
        LOG.warning("[%s] %d malformed line(s) kept in _corrupt_record", entity, corrupt_rows)

    LOG.info("[%s] wrote %s: file=%s, delimiter=%r, columns=%d, rows=%d, corrupt=%d",
             entity, table, path, delimiter, len(columns), rows_written, corrupt_rows)
    return {"table": table, "rows": rows_written, "columns": len(columns),
            "corrupt_rows": corrupt_rows, "status": status}


def log_summary(summaries: List[Dict]) -> None:
    header = f"{'table':<55} {'rows':>10} {'columns':>8} {'corrupt':>8}  status"
    lines = [header, "-" * len(header)]
    for s in summaries:
        lines.append(f"{s['table']:<55} {s['rows']:>10,} {s['columns']:>8} {s['corrupt_rows']:>8}  {s['status']}")
    LOG.info("Bronze summary\n%s", "\n".join(lines))


def main() -> None:
    configure_logging()
    spark = SparkSession.builder.getOrCreate()
    run_id = str(uuid.uuid4())
    LOG.info("Bronze run started, pipeline_run_id=%s", run_id)

    ensure_schema(spark)

    files = list_volume_files(spark, CONFIG["volume_path"])
    matched = match_source_files(files)

    ingested_at = spark.sql("SELECT current_timestamp() AS ts").collect()[0]["ts"]
    LOG.info("Ingestion timestamp for this run: %s", ingested_at)

    summaries = []
    for entity in CONFIG["source_files"]:
        file_name, path = matched[entity]
        summaries.append(ingest_one_file(spark, entity, file_name, path, ingested_at))

    log_summary(summaries)
    LOG.info("Bronze run finished, pipeline_run_id=%s", run_id)


if __name__ == "__main__":
    main()
