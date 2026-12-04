# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3f995b10-546d-4de5-b9ba-b90c321a4250",
# META       "default_lakehouse_name": "lh_faers_silver",
# META       "default_lakehouse_workspace_id": "f608591d-5e98-4d0a-8e84-cc415f6cf980",
# META       "known_lakehouses": [
# META         {
# META           "id": "5961a181-e685-4819-a8fe-df79e31ef34a"
# META         },
# META         {
# META           "id": "3f995b10-546d-4de5-b9ba-b90c321a4250"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # FAERS Bronze → Silver ingestion
# 
# This notebook stages the downloaded openFDA FAERS ZIP files from the Bronze Lakehouse, validates and extracts their JSON, and publishes three managed Silver Delta tables:
# 
# - `faers_report`: one row per report version
# - `faers_report_drug`: one row per report version + drug index
# - `faers_report_reaction`: one row per report version + reaction index
# 
# Silver retains the original openFDA field names where the Gold notebook expects them; the final consumer-facing `snake_case` renaming happens in Gold.
# 
# The Silver Lakehouse must remain attached as the default Lakehouse because ZIP extraction uses `/lakehouse/default`.


# CELL ********************

from __future__ import annotations

import hashlib
import os
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence
from urllib.parse import urlparse

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

WORKSPACE = "faers"
BRONZE_LAKEHOUSE = "lh_faers_bronze"
SILVER_LAKEHOUSE = "lh_faers_silver"
SCHEMA = "dbo"

BRONZE_EVENT_PATH = (
    "abfss://{WORKSPACE}@onelake.dfs.fabric.microsoft.com/"
    "{BRONZE_LAKEHOUSE}.Lakehouse/Files/bronze/openfda/drug/event"
)

STAGING_ROOT_REL = "Files/_staging/openfda/drug/event"
ZIP_STAGE_REL = f"{STAGING_ROOT_REL}/zips"
JSON_STAGE_REL = f"{STAGING_ROOT_REL}/json"

ZIP_STAGE_LOCAL = "/lakehouse/default/Files/_staging/openfda/drug/event/zips"
JSON_STAGE_LOCAL = "/lakehouse/default/Files/_staging/openfda/drug/event/json"


try:
    fs = notebookutils.fs
except NameError:
    fs = mssparkutils.fs


def table_name(table: str) -> str:
    """Return a fully qualified managed-table name."""
    return ".".join(
        f"`{part}`"
        for part in [WORKSPACE, SILVER_LAKEHOUSE, SCHEMA, table]
    )


def list_zip_files(path: str) -> list[str]:
    """Recursively find the openFDA .json.zip files below a OneLake path."""
    zip_files: list[str] = []

    for item in fs.ls(path):
        if item.isDir:
            zip_files.extend(list_zip_files(item.path))
        elif item.name.lower().endswith(".json.zip"):
            zip_files.append(item.path)

    return sorted(zip_files)


def safe_staged_zip_name(source_path: str) -> str:
    """Create a short, unique local filename for a source ZIP."""
    source_name = Path(urlparse(source_path).path).name
    source_hash = hashlib.sha1(
        source_path.encode("utf-8")
    ).hexdigest()[:12]

    return f"{source_hash}__{source_name}"


def safely_extract_zip(zip_path: str, output_directory: str) -> None:
    """Validate a ZIP and extract it without allowing path traversal."""
    destination = Path(output_directory).resolve()
    destination.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path) as archive:
        bad_member = archive.testzip()

        if bad_member is not None:
            raise ValueError(
                f"Corrupt member in {zip_path}: {bad_member}"
            )

        for member in archive.infolist():
            member_path = (destination / member.filename).resolve()

            if (
                member_path != destination
                and destination not in member_path.parents
            ):
                raise ValueError(
                    f"Unsafe ZIP member path in {zip_path}: "
                    f"{member.filename}"
                )

        archive.extractall(destination)


def struct_fields(
    dataframe: DataFrame,
    column_name: str,
) -> set[str]:
    """Return the field names of a top-level struct column."""
    for field in dataframe.schema.fields:
        if (
            field.name == column_name
            and isinstance(field.dataType, StructType)
        ):
            return set(field.dataType.fieldNames())

    return set()


def optional_top_level(
    dataframe: DataFrame,
    source_name: str,
    alias_name: str | None = None,
    data_type: str = "string",
):
    """Select a top-level source column, or a typed null when absent."""
    output_name = alias_name or source_name

    if source_name in dataframe.columns:
        return F.col(source_name).cast(data_type).alias(output_name)

    return F.lit(None).cast(data_type).alias(output_name)


def optional_nested(
    dataframe: DataFrame,
    struct_name: str,
    field_name: str,
    alias_name: str | None = None,
    data_type: str = "string",
):
    """Select a nested struct field, or a typed null when absent."""
    output_name = alias_name or field_name

    if field_name in struct_fields(dataframe, struct_name):
        return (
            F.col(f"{struct_name}.{field_name}")
            .cast(data_type)
            .alias(output_name)
        )

    return F.lit(None).cast(data_type).alias(output_name)


def add_report_version_id(dataframe: DataFrame) -> DataFrame:
    """Create a stable report-version key only when both parts exist."""
    report_id = F.trim(F.col("safetyreportid").cast("string"))
    report_version = F.trim(
        F.col("safetyreportversion").cast("string")
    )

    return dataframe.withColumn(
        "report_version_id",
        F.when(
            report_id.isNotNull()
            & (report_id != "")
            & report_version.isNotNull()
            & (report_version != ""),
            F.concat_ws("|", report_id, report_version),
        ).otherwise(F.lit(None).cast("string")),
    )


def ensure_string_columns(
    dataframe: DataFrame,
    column_names: Sequence[str],
) -> DataFrame:
    """Add expected optional source columns as nullable strings."""
    result = dataframe

    for column_name in column_names:
        if column_name not in result.columns:
            result = result.withColumn(
                column_name,
                F.lit(None).cast("string"),
            )

    return result


def require_columns(
    dataframe: DataFrame,
    required_columns: Sequence[str],
    dataframe_name: str,
) -> None:
    """Fail clearly when an expected output column is absent."""
    missing = [
        column_name
        for column_name in required_columns
        if column_name not in dataframe.columns
    ]

    if missing:
        raise ValueError(
            f"{dataframe_name} is missing required columns: "
            + ", ".join(missing)
        )


def duplicate_key_count(
    dataframe: DataFrame,
    key_columns: Sequence[str],
) -> int:
    """Return the number of duplicated key combinations."""
    return (
        dataframe
        .groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def write_silver_table(
    dataframe: DataFrame,
    table: str,
) -> None:
    """Overwrite one managed Silver Delta table."""
    target = table_name(table)
    print(f"Writing {target}")

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Reset staging, copy the Bronze ZIP files, and extract their JSON
# ---------------------------------------------------------------------

if not os.path.exists("/lakehouse/default"):
    raise RuntimeError(
        "No default Lakehouse mount was found. Attach "
        "lh_faers_silver as this notebook's default Lakehouse "
        "and restart the Spark session."
    )

if fs.exists(STAGING_ROOT_REL):
    fs.rm(STAGING_ROOT_REL, True)

fs.mkdirs(ZIP_STAGE_REL)
fs.mkdirs(JSON_STAGE_REL)

zip_paths = list_zip_files(BRONZE_EVENT_PATH)

if not zip_paths:
    raise FileNotFoundError(
        f"No .json.zip files were found below {BRONZE_EVENT_PATH}"
    )

print(f"Found {len(zip_paths)} Bronze ZIP file(s).")

for source_path in zip_paths:
    staged_name = safe_staged_zip_name(source_path)
    destination_path = f"{ZIP_STAGE_REL}/{staged_name}"
    fs.cp(source_path, destination_path, True)

for root, _, filenames in os.walk(ZIP_STAGE_LOCAL):
    for filename in filenames:
        if not filename.lower().endswith(".json.zip"):
            continue

        zip_path = os.path.join(root, filename)
        archive_name = filename.removesuffix(".json.zip")
        output_directory = os.path.join(
            JSON_STAGE_LOCAL,
            archive_name,
        )

        safely_extract_zip(
            zip_path,
            output_directory,
        )

json_files = sorted(
    str(path)
    for path in Path(JSON_STAGE_LOCAL).rglob("*.json")
)

if not json_files:
    raise FileNotFoundError(
        "The ZIP files were copied, but no JSON files were extracted."
    )

print(f"Extracted {len(json_files)} JSON file(s).")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Read the extracted openFDA JSON and create one row per report version
# ---------------------------------------------------------------------

raw_json = (
    spark.read
    .option("multiLine", "true")
    .option("recursiveFileLookup", "true")
    .json(JSON_STAGE_REL)
)

if "results" not in raw_json.columns:
    raise ValueError(
        "The extracted JSON does not contain an openFDA 'results' array."
    )

ingested_at_utc = datetime.now(timezone.utc).replace(tzinfo=None)

reports_full = (
    raw_json
    .select(
        F.explode("results").alias("report"),
        F.input_file_name().alias("_source_file"),
    )
    .select(
        "report.*",
        "_source_file",
    )
    .withColumn(
        "_silver_ingested_at",
        F.lit(ingested_at_utc).cast("timestamp"),
    )
)

require_columns(
    reports_full,
    [
        "safetyreportid",
        "safetyreportversion",
        "patient",
    ],
    "reports_full",
)

patient_fields = struct_fields(reports_full, "patient")

for required_array in ["drug", "reaction"]:
    if required_array not in patient_fields:
        raise ValueError(
            f"patient.{required_array} is absent from the inferred JSON schema."
        )

reports_full = (
    add_report_version_id(reports_full)
    .persist(StorageLevel.MEMORY_AND_DISK)
)

source_report_rows = reports_full.count()

if source_report_rows == 0:
    raise ValueError("The openFDA files produced zero report rows.")

print(f"Source report-version rows: {source_report_rows}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Build the three Silver DataFrames expected by the Gold notebook
# ---------------------------------------------------------------------

REPORT_COLUMNS = [
    "report_version_id",
    "safetyreportid",
    "safetyreportversion",

    "authoritynumb",
    "companynumb",
    "duplicate",
    "fulfillexpeditecriteria",
    "occurcountry",
    "primarysourcecountry",
    "reporttype",

    "receiptdate",
    "receiptdateformat",
    "receipt_date",
    "receivedate",
    "receivedateformat",
    "received_date",
    "transmissiondate",
    "transmissiondateformat",
    "transmission_date",

    "serious",
    "seriousnesscongenitalanomali",
    "seriousnessdeath",
    "seriousnessdisabling",
    "seriousnesshospitalization",
    "seriousnesslifethreatening",
    "seriousnessother",

    "patientonsetage",
    "patientonsetageunit",
    "patientagegroup",
    "patientsex",
    "patientweight",

    "_source_file",
    "_silver_ingested_at",
]

faers_report = (
    reports_full
    .select(
        "report_version_id",
        optional_top_level(reports_full, "safetyreportid"),
        optional_top_level(reports_full, "safetyreportversion"),

        optional_top_level(reports_full, "authoritynumb"),
        optional_top_level(reports_full, "companynumb"),
        optional_top_level(reports_full, "duplicate"),
        optional_top_level(reports_full, "fulfillexpeditecriteria"),
        optional_top_level(reports_full, "occurcountry"),
        optional_top_level(reports_full, "primarysourcecountry"),
        optional_top_level(reports_full, "reporttype"),

        optional_top_level(reports_full, "receiptdate"),
        optional_top_level(reports_full, "receiptdateformat"),
        optional_top_level(reports_full, "receivedate"),
        optional_top_level(reports_full, "receivedateformat"),
        optional_top_level(reports_full, "transmissiondate"),
        optional_top_level(reports_full, "transmissiondateformat"),

        optional_top_level(reports_full, "serious"),
        optional_top_level(
            reports_full,
            "seriousnesscongenitalanomali",
        ),
        optional_top_level(reports_full, "seriousnessdeath"),
        optional_top_level(reports_full, "seriousnessdisabling"),
        optional_top_level(
            reports_full,
            "seriousnesshospitalization",
        ),
        optional_top_level(
            reports_full,
            "seriousnesslifethreatening",
        ),
        optional_top_level(reports_full, "seriousnessother"),

        optional_nested(
            reports_full,
            "patient",
            "patientonsetage",
        ),
        optional_nested(
            reports_full,
            "patient",
            "patientonsetageunit",
        ),
        optional_nested(
            reports_full,
            "patient",
            "patientagegroup",
        ),
        optional_nested(
            reports_full,
            "patient",
            "patientsex",
        ),
        optional_nested(
            reports_full,
            "patient",
            "patientweight",
            data_type="double",
        ),

        "_source_file",
        "_silver_ingested_at",
    )
    .withColumn(
        "receipt_date",
        F.to_date("receiptdate", "yyyyMMdd"),
    )
    .withColumn(
        "received_date",
        F.to_date("receivedate", "yyyyMMdd"),
    )
    .withColumn(
        "transmission_date",
        F.to_date("transmissiondate", "yyyyMMdd"),
    )
    .select(*REPORT_COLUMNS)
)


DRUG_REQUIRED_SOURCE_COLUMNS = [
    "medicinalproduct",
    "drugcharacterization",
    "drugindication",
    "drugadministrationroute",
    "drugdosagetext",
    "actiondrug",
    "drugstartdate",
    "drugenddate",
]

faers_report_drug = (
    reports_full
    .select(
        "report_version_id",
        "safetyreportid",
        "safetyreportversion",
        F.posexplode("patient.drug").alias(
            "drug_index",
            "drug",
        ),
        "_silver_ingested_at",
    )
    .select(
        "report_version_id",
        "safetyreportid",
        "safetyreportversion",
        "drug_index",
        "drug.*",
        "_silver_ingested_at",
    )
)

faers_report_drug = ensure_string_columns(
    faers_report_drug,
    DRUG_REQUIRED_SOURCE_COLUMNS,
)

if (
    "activesubstance" in faers_report_drug.columns
    and "activesubstancename"
    in struct_fields(faers_report_drug, "activesubstance")
):
    faers_report_drug = faers_report_drug.withColumn(
        "activesubstancename",
        F.col("activesubstance.activesubstancename"),
    )
elif "activesubstancename" not in faers_report_drug.columns:
    faers_report_drug = faers_report_drug.withColumn(
        "activesubstancename",
        F.lit(None).cast("string"),
    )

drug_leading_columns = [
    "report_version_id",
    "safetyreportid",
    "safetyreportversion",
    "drug_index",
    *DRUG_REQUIRED_SOURCE_COLUMNS,
    "activesubstancename",
]

drug_remaining_columns = sorted(
    column_name
    for column_name in faers_report_drug.columns
    if column_name
    not in {
        *drug_leading_columns,
        "_silver_ingested_at",
    }
)

faers_report_drug = faers_report_drug.select(
    *drug_leading_columns,
    *drug_remaining_columns,
    "_silver_ingested_at",
)


REACTION_REQUIRED_SOURCE_COLUMNS = [
    "reactionmeddrapt",
    "reactionmeddraversionpt",
    "reactionoutcome",
]

faers_report_reaction = (
    reports_full
    .select(
        "report_version_id",
        "safetyreportid",
        "safetyreportversion",
        F.posexplode("patient.reaction").alias(
            "reaction_index",
            "reaction",
        ),
        "_silver_ingested_at",
    )
    .select(
        "report_version_id",
        "safetyreportid",
        "safetyreportversion",
        "reaction_index",
        "reaction.*",
        "_silver_ingested_at",
    )
)

faers_report_reaction = ensure_string_columns(
    faers_report_reaction,
    REACTION_REQUIRED_SOURCE_COLUMNS,
)

reaction_leading_columns = [
    "report_version_id",
    "safetyreportid",
    "safetyreportversion",
    "reaction_index",
    *REACTION_REQUIRED_SOURCE_COLUMNS,
]

reaction_remaining_columns = sorted(
    column_name
    for column_name in faers_report_reaction.columns
    if column_name
    not in {
        *reaction_leading_columns,
        "_silver_ingested_at",
    }
)

faers_report_reaction = faers_report_reaction.select(
    *reaction_leading_columns,
    *reaction_remaining_columns,
    "_silver_ingested_at",
)


silver_tables = {
    "faers_report": faers_report.persist(
        StorageLevel.MEMORY_AND_DISK
    ),
    "faers_report_drug": faers_report_drug.persist(
        StorageLevel.MEMORY_AND_DISK
    ),
    "faers_report_reaction": faers_report_reaction.persist(
        StorageLevel.MEMORY_AND_DISK
    ),
}

silver_row_counts = {
    table: dataframe.count()
    for table, dataframe in silver_tables.items()
}

for table, row_count in silver_row_counts.items():
    print(f"{table}: {row_count} rows")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Pre-write QA: grain, lineage, row completeness, and schema contract
# ---------------------------------------------------------------------

GOLD_REQUIRED_REPORT_COLUMNS = [
    "report_version_id",
    "safetyreportid",
    "safetyreportversion",
    "received_date",
    "receipt_date",
    "transmission_date",
    "serious",
    "seriousnessdeath",
    "seriousnesshospitalization",
    "seriousnesslifethreatening",
    "seriousnessdisabling",
    "seriousnesscongenitalanomali",
    "seriousnessother",
    "patientonsetage",
    "patientonsetageunit",
    "patientagegroup",
    "patientsex",
    "patientweight",
    "reporttype",
    "occurcountry",
    "primarysourcecountry",
    "_source_file",
    "_silver_ingested_at",
]

GOLD_REQUIRED_DRUG_COLUMNS = [
    "report_version_id",
    "drug_index",
    "medicinalproduct",
    "drugcharacterization",
    "drugindication",
    "drugadministrationroute",
    "drugdosagetext",
    "actiondrug",
    "drugstartdate",
    "drugenddate",
    "activesubstancename",
    "_silver_ingested_at",
]

GOLD_REQUIRED_REACTION_COLUMNS = [
    "report_version_id",
    "reaction_index",
    "reactionmeddrapt",
    "reactionmeddraversionpt",
    "reactionoutcome",
    "_silver_ingested_at",
]

require_columns(
    faers_report,
    GOLD_REQUIRED_REPORT_COLUMNS,
    "faers_report",
)
require_columns(
    faers_report_drug,
    GOLD_REQUIRED_DRUG_COLUMNS,
    "faers_report_drug",
)
require_columns(
    faers_report_reaction,
    GOLD_REQUIRED_REACTION_COLUMNS,
    "faers_report_reaction",
)

parent_ids = faers_report.select("report_version_id").distinct()

expected_drug_rows = (
    reports_full
    .select(
        F.sum(
            F.when(
                F.col("patient.drug").isNull(),
                F.lit(0),
            ).otherwise(
                F.size("patient.drug")
            )
        ).alias("row_count")
    )
    .first()["row_count"]
    or 0
)

expected_reaction_rows = (
    reports_full
    .select(
        F.sum(
            F.when(
                F.col("patient.reaction").isNull(),
                F.lit(0),
            ).otherwise(
                F.size("patient.reaction")
            )
        ).alias("row_count")
    )
    .first()["row_count"]
    or 0
)

qa_results = {
    "null_report_version_ids": (
        faers_report
        .filter(F.col("report_version_id").isNull())
        .count()
    ),
    "duplicate_report_keys": duplicate_key_count(
        faers_report,
        ["report_version_id"],
    ),
    "null_drug_indexes": (
        faers_report_drug
        .filter(F.col("drug_index").isNull())
        .count()
    ),
    "duplicate_drug_keys": duplicate_key_count(
        faers_report_drug,
        ["report_version_id", "drug_index"],
    ),
    "null_reaction_indexes": (
        faers_report_reaction
        .filter(F.col("reaction_index").isNull())
        .count()
    ),
    "duplicate_reaction_keys": duplicate_key_count(
        faers_report_reaction,
        ["report_version_id", "reaction_index"],
    ),
    "orphan_drug_report_ids": (
        faers_report_drug
        .select("report_version_id")
        .distinct()
        .join(
            parent_ids,
            on="report_version_id",
            how="left_anti",
        )
        .count()
    ),
    "orphan_reaction_report_ids": (
        faers_report_reaction
        .select("report_version_id")
        .distinct()
        .join(
            parent_ids,
            on="report_version_id",
            how="left_anti",
        )
        .count()
    ),
    "drug_row_count_difference": (
        silver_row_counts["faers_report_drug"]
        - expected_drug_rows
    ),
    "reaction_row_count_difference": (
        silver_row_counts["faers_report_reaction"]
        - expected_reaction_rows
    ),
}

for check_name, check_value in qa_results.items():
    print(f"{check_name}: {check_value}")

failed_checks = {
    check_name: check_value
    for check_name, check_value in qa_results.items()
    if check_value != 0
}

if failed_checks:
    raise ValueError(
        "Critical Bronze-to-Silver QA checks failed: "
        + str(failed_checks)
    )

for source_column, parsed_column in [
    ("receiptdate", "receipt_date"),
    ("receivedate", "received_date"),
    ("transmissiondate", "transmission_date"),
]:
    failure_count = (
        faers_report
        .filter(
            F.col(source_column).isNotNull()
            & (F.trim(F.col(source_column)) != "")
            & F.col(parsed_column).isNull()
        )
        .count()
    )

    print(
        f"Unparseable {source_column} values: {failure_count}"
    )

reports_without_drugs = (
    parent_ids
    .join(
        faers_report_drug
        .select("report_version_id")
        .distinct(),
        on="report_version_id",
        how="left_anti",
    )
    .count()
)

reports_without_reactions = (
    parent_ids
    .join(
        faers_report_reaction
        .select("report_version_id")
        .distinct(),
        on="report_version_id",
        how="left_anti",
    )
    .count()
)

print("Reports without drug rows:", reports_without_drugs)
print("Reports without reaction rows:", reports_without_reactions)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Write the final managed Silver Delta tables
# ---------------------------------------------------------------------

for table, dataframe in silver_tables.items():
    write_silver_table(
        dataframe,
        table,
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Reload the persisted tables and verify counts and column order
# ---------------------------------------------------------------------

persisted_silver_tables = {
    table: spark.table(table_name(table))
    for table in silver_tables
}

for table, in_memory_dataframe in silver_tables.items():
    persisted_dataframe = persisted_silver_tables[table]

    in_memory_count = silver_row_counts[table]
    persisted_count = persisted_dataframe.count()

    if persisted_count != in_memory_count:
        raise ValueError(
            f"{table} row-count mismatch: "
            f"in memory={in_memory_count}, "
            f"persisted={persisted_count}"
        )

    if persisted_dataframe.columns != in_memory_dataframe.columns:
        raise ValueError(
            f"{table} persisted column names/order differ "
            "from the final in-memory DataFrame."
        )

    print(
        f"{table}: {persisted_count} rows; "
        f"{len(persisted_dataframe.columns)} columns; verified"
    )

for dataframe in silver_tables.values():
    dataframe.unpersist()

reports_full.unpersist()

print("\nBronze-to-Silver build completed successfully.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Downstream contract
# 
# The notebook writes the three managed tables consumed by the cleaned Silver → Gold notebook:
# 
# - `faers.lh_faers_silver.dbo.faers_report`
# - `faers.lh_faers_silver.dbo.faers_report_drug`
# - `faers.lh_faers_silver.dbo.faers_report_reaction`
# 
# Do not manually rename the original openFDA fields in Silver unless the Gold notebook is updated at the same time. Gold is where the published dimensional model receives consistent `snake_case` names.

