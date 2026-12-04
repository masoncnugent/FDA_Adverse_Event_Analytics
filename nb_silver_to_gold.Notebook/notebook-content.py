# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "201f51a6-c21f-4cf0-b8ed-fe5abbf975bb",
# META       "default_lakehouse_name": "lh_faers_gold",
# META       "default_lakehouse_workspace_id": "f608591d-5e98-4d0a-8e84-cc415f6cf980",
# META       "known_lakehouses": [
# META         {
# META           "id": "201f51a6-c21f-4cf0-b8ed-fe5abbf975bb"
# META         },
# META         {
# META           "id": "3f995b10-546d-4de5-b9ba-b90c321a4250"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # FAERS Silver → Gold transformation
# 
# This notebook rebuilds the Gold FAERS model from the Silver tables in a deterministic order.
# 
# ## Output grains
# 
# - `fact_report`: one row per `report_version_id`
# - `fact_report_drug`: one row per `report_version_id` + `drug_index`
# - `fact_report_reaction`: one row per `report_version_id` + `reaction_index`
# - `dim_drug`: one row per `drug_key`
# - `dim_reaction`: one row per `reaction_key`
# - `dim_date`: one row per calendar date
# 
# All published Gold columns use `snake_case`. Raw source values are retained where they are useful for lineage, while normalized/display fields are added alongside them.


# CELL ********************

from __future__ import annotations

import re
from typing import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

WORKSPACE = "faers"
SILVER_LAKEHOUSE = "lh_faers_silver"
GOLD_LAKEHOUSE = "lh_faers_gold"
SCHEMA = "dbo"


def table_name(lakehouse: str, table: str) -> str:
    """Return a fully qualified Fabric table name."""
    return ".".join(
        f"`{part}`"
        for part in [WORKSPACE, lakehouse, SCHEMA, table]
    )


# ---------------------------------------------------------------------
# Shared transformation helpers
# ---------------------------------------------------------------------

def code_one_is_true(column_name: str) -> Column:
    """Interpret a source code of string/integer 1 as True; otherwise False."""
    return F.coalesce(
        F.trim(F.col(column_name).cast("string")) == F.lit("1"),
        F.lit(False),
    )


def normalize_text(column: Column) -> Column:
    """
    Trim outer whitespace, collapse internal whitespace, and uppercase text.
    Null values remain null.
    """
    return F.upper(
        F.regexp_replace(
            F.trim(column.cast("string")),
            r"\s+",
            " ",
        )
    )


def normalize_clinical_term(column: Column) -> Column:
    """
    Normalize clinical text and repair narrowly identifiable caret-for-
    apostrophe patterns without changing legitimate expressions such as 10^9/L.
    """
    normalized = normalize_text(column)

    # BURKITT^S -> BURKITT'S; CROHN^S -> CROHN'S
    normalized = F.regexp_replace(
        normalized,
        r"([A-Z])\^([A-Z])",
        "$1'$2",
    )

    # 5^-PHOSPHATE -> 5'-PHOSPHATE; does not match 10^9/L
    normalized = F.regexp_replace(
        normalized,
        r"([0-9])\^(-[A-Z])",
        "$1'$2",
    )

    # GRAVES^ DISEASE -> GRAVES' DISEASE
    normalized = F.regexp_replace(
        normalized,
        r"\b([A-Z]+S)\^(\s+[A-Z])",
        "$1'$2",
    )

    return normalized


def require_columns(
    df: DataFrame,
    required_columns: Sequence[str],
    dataframe_name: str,
) -> None:
    """Fail clearly when an expected source or output column is absent."""
    missing = [
        column_name
        for column_name in required_columns
        if column_name not in df.columns
    ]

    if missing:
        raise ValueError(
            f"{dataframe_name} is missing required columns: "
            + ", ".join(missing)
        )


def select_columns(
    df: DataFrame,
    ordered_columns: Sequence[str],
    dataframe_name: str,
) -> DataFrame:
    """Validate and return a DataFrame with an explicit column order."""
    require_columns(df, ordered_columns, dataframe_name)
    return df.select(*ordered_columns)


def assert_snake_case_columns(
    df: DataFrame,
    dataframe_name: str,
) -> None:
    """Reject published columns that are not lower snake_case."""
    pattern = re.compile(r"^_?[a-z][a-z0-9]*(?:_[a-z0-9]+)*$")

    invalid = [
        column_name
        for column_name in df.columns
        if not pattern.fullmatch(column_name)
    ]

    if invalid:
        raise ValueError(
            f"{dataframe_name} has non-snake-case columns: "
            + ", ".join(invalid)
        )


def duplicate_key_count(
    df: DataFrame,
    key_columns: Sequence[str],
) -> int:
    """Return the number of duplicated key combinations."""
    return (
        df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def write_gold_table(
    dataframe: DataFrame,
    table: str,
) -> None:
    """Overwrite one managed Gold Delta table with its current schema."""
    target = table_name(GOLD_LAKEHOUSE, table)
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
# Load Silver source tables
# ---------------------------------------------------------------------

silver_report = spark.table(
    table_name(SILVER_LAKEHOUSE, "faers_report")
)

silver_report_drug = spark.table(
    table_name(SILVER_LAKEHOUSE, "faers_report_drug")
)

silver_report_reaction = spark.table(
    table_name(SILVER_LAKEHOUSE, "faers_report_reaction")
)

require_columns(
    silver_report,
    [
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
        "_source_file",
        "_silver_ingested_at",
    ],
    "silver_report",
)

require_columns(
    silver_report_drug,
    [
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
        "_silver_ingested_at",
    ],
    "silver_report_drug",
)

require_columns(
    silver_report_reaction,
    [
        "report_version_id",
        "reaction_index",
        "reactionmeddrapt",
        "reactionmeddraversionpt",
        "reactionoutcome",
        "_silver_ingested_at",
    ],
    "silver_report_reaction",
)

print("Silver report rows:", silver_report.count())
print("Silver drug rows:", silver_report_drug.count())
print("Silver reaction rows:", silver_report_reaction.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Build fact_report before reaction-derived QA fields
# ---------------------------------------------------------------------

age_value = F.col("patientonsetage").cast("double")
age_unit_code = F.trim(F.col("patientonsetageunit").cast("string"))
neonate_limit_years = 28 / 365.25

fact_report = (
    silver_report

    # Identity and source metadata
    .withColumn(
        "safety_report_id",
        F.trim(F.col("safetyreportid").cast("string")),
    )
    .withColumn(
        "report_version_number",
        F.col("safetyreportversion").cast("int"),
    )

    # Date-derived fields
    .withColumn(
        "received_date_key",
        F.date_format("received_date", "yyyyMMdd").cast("int"),
    )
    .withColumn(
        "receipt_date_key",
        F.date_format("receipt_date", "yyyyMMdd").cast("int"),
    )
    .withColumn(
        "transmission_date_key",
        F.date_format("transmission_date", "yyyyMMdd").cast("int"),
    )
    .withColumn(
        "had_follow_up",
        F.coalesce(
            F.col("report_version_number") > F.lit(1),
            F.lit(False),
        ),
    )
    .withColumn(
        "days_to_latest_information",
        F.datediff(
            F.col("receipt_date"),
            F.col("received_date"),
        ),
    )

    # Readable metadata names
    .withColumn("report_type", F.col("reporttype"))
    .withColumn("occurrence_country", F.col("occurcountry"))
    .withColumn(
        "primary_source_country",
        F.col("primarysourcecountry"),
    )

    # Patient fields
    .withColumn("patient_onset_age", age_value)
    .withColumn(
        "patient_onset_age_unit_code",
        age_unit_code,
    )
    .withColumn(
        "patient_age_group_code",
        F.trim(F.col("patientagegroup").cast("string")),
    )
    .withColumn(
        "patient_sex_code",
        F.trim(F.col("patientsex").cast("string")),
    )
    .withColumn(
        "patient_weight",
        F.col("patientweight").cast("double"),
    )
    .withColumn(
        "patient_age_years",
        F.when(age_unit_code == "800", age_value * 10)          # Decades
        .when(age_unit_code == "801", age_value)                # Years
        .when(age_unit_code == "802", age_value / 12)           # Months
        .when(age_unit_code == "803", age_value / 52.142857)    # Weeks
        .when(age_unit_code == "804", age_value / 365.25)       # Days
        .when(
            age_unit_code == "805",
            age_value / (365.25 * 24),
        ),                                                      # Hours
    )
    .withColumn(
        "derived_age_group",
        F.when(
            F.col("patient_age_years").isNull()
            | (F.col("patient_age_years") < 0),
            F.lit(None).cast("string"),
        )
        .when(
            F.col("patient_age_years") < neonate_limit_years,
            F.lit("Neonate"),
        )
        .when(F.col("patient_age_years") < 2, F.lit("Infant"))
        .when(F.col("patient_age_years") < 12, F.lit("Child"))
        .when(
            F.col("patient_age_years") < 18,
            F.lit("Adolescent"),
        )
        .when(F.col("patient_age_years") < 65, F.lit("Adult"))
        .otherwise(F.lit("Elderly")),
    )
    .withColumn(
        "reported_age_group",
        F.when(F.col("patient_age_group_code") == "0", "Foetus")
        .when(F.col("patient_age_group_code") == "1", "Neonate")
        .when(F.col("patient_age_group_code") == "2", "Infant")
        .when(F.col("patient_age_group_code") == "3", "Child")
        .when(
            F.col("patient_age_group_code") == "4",
            "Adolescent",
        )
        .when(F.col("patient_age_group_code") == "5", "Adult")
        .when(F.col("patient_age_group_code") == "6", "Elderly"),
    )
    .withColumn(
        "analysis_age_group",
        F.coalesce(
            F.col("derived_age_group"),
            F.col("reported_age_group"),
        ),
    )
    .withColumn(
        "age_group_display",
        F.when(
            F.col("analysis_age_group").isNull()
            | (F.trim(F.col("analysis_age_group")) == ""),
            F.lit("Unknown"),
        ).otherwise(F.trim(F.col("analysis_age_group"))),
    )
    .withColumn(
        "age_group_source",
        F.when(
            F.col("derived_age_group").isNotNull(),
            F.lit("Derived from onset age"),
        )
        .when(
            F.col("reported_age_group").isNotNull(),
            F.lit("Reported age group"),
        )
        .otherwise(F.lit("Unknown")),
    )

    # Report-level seriousness flags
    .withColumn("is_serious", code_one_is_true("serious"))
    .withColumn(
        "involved_death",
        code_one_is_true("seriousnessdeath"),
    )
    .withColumn(
        "involved_hospitalization",
        code_one_is_true("seriousnesshospitalization"),
    )
    .withColumn(
        "was_life_threatening",
        code_one_is_true("seriousnesslifethreatening"),
    )
    .withColumn(
        "involved_disability",
        code_one_is_true("seriousnessdisabling"),
    )
    .withColumn(
        "involved_congenital_anomaly",
        code_one_is_true("seriousnesscongenitalanomali"),
    )
    .withColumn(
        "involved_other_serious_outcome",
        code_one_is_true("seriousnessother"),
    )
)

duplicate_source_report_keys = duplicate_key_count(
    fact_report,
    ["report_version_id"],
)

if duplicate_source_report_keys:
    raise ValueError(
        "fact_report cannot be used as the parent grain because "
        f"{duplicate_source_report_keys} report_version_id values are duplicated."
    )

report_keys = fact_report.select(
    "report_version_id",
    "_source_file",
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Build fact_report_drug and dim_drug
# ---------------------------------------------------------------------

drug_source = silver_report_drug.join(
    report_keys,
    on="report_version_id",
    how="inner",
)

if "activesubstance" in drug_source.columns:
    active_substance_expression = F.col(
        "activesubstance.activesubstancename"
    )
elif "activesubstancename" in drug_source.columns:
    active_substance_expression = F.col("activesubstancename")
else:
    raise ValueError(
        "No active-substance source field was found in silver_report_drug."
    )

role_code = F.trim(
    F.coalesce(
        F.col("drugcharacterization").cast("string"),
        F.lit(""),
    )
)

fact_report_drug = (
    drug_source
    .withColumn("medicinal_product", F.col("medicinalproduct"))
    .withColumn(
        "medicinal_product_normalized",
        normalize_text(F.col("medicinalproduct")),
    )
    .withColumn(
        "active_substance_name",
        active_substance_expression,
    )
    .withColumn(
        "active_substance_normalized",
        normalize_text(active_substance_expression),
    )
    .withColumn(
        "drug_key",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(
                    F.col("medicinal_product_normalized"),
                    F.lit("<UNKNOWN>"),
                ),
                F.coalesce(
                    F.col("active_substance_normalized"),
                    F.lit("<UNKNOWN>"),
                ),
            ),
            256,
        ),
    )
    .withColumn(
        "drug_characterization",
        role_code,
    )
    .withColumn(
        "drug_role",
        F.when(role_code == "1", F.lit("Suspect"))
        .when(role_code == "2", F.lit("Concomitant"))
        .when(role_code == "3", F.lit("Interacting"))
        .when(
            (role_code == "4") | (role_code == ""),
            F.lit("Unknown"),
        )
        .otherwise(
            F.concat(
                F.lit("Unknown code: "),
                role_code,
            )
        ),
    )
    .withColumn("drug_indication", F.col("drugindication"))
    .withColumn(
        "drug_indication_normalized",
        normalize_clinical_term(F.col("drugindication")),
    )
    .withColumn(
        "drug_administration_route",
        F.col("drugadministrationroute"),
    )
    .withColumn("drug_dosage_text", F.col("drugdosagetext"))
    .withColumn("action_drug", F.col("actiondrug"))
    .withColumn("drug_start_date", F.col("drugstartdate"))
    .withColumn("drug_end_date", F.col("drugenddate"))
)

DRUG_COLUMNS = [
    "report_version_id",
    "drug_index",
    "drug_key",
    "medicinal_product",
    "medicinal_product_normalized",
    "active_substance_name",
    "active_substance_normalized",
    "drug_characterization",
    "drug_role",
    "drug_indication",
    "drug_indication_normalized",
    "drug_administration_route",
    "drug_dosage_text",
    "action_drug",
    "drug_start_date",
    "drug_end_date",
    "_source_file",
    "_silver_ingested_at",
]

fact_report_drug = select_columns(
    fact_report_drug,
    DRUG_COLUMNS,
    "fact_report_drug",
)

dim_drug = (
    fact_report_drug
    .groupBy("drug_key")
    .agg(
        F.min("medicinal_product").alias("medicinal_product"),
        F.min("medicinal_product_normalized").alias(
            "medicinal_product_normalized"
        ),
        F.min("active_substance_name").alias(
            "active_substance_name"
        ),
        F.min("active_substance_normalized").alias(
            "active_substance_normalized"
        ),
    )
    .select(
        "drug_key",
        "medicinal_product",
        "medicinal_product_normalized",
        "active_substance_name",
        "active_substance_normalized",
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Build fact_report_reaction and dim_reaction
# ---------------------------------------------------------------------

reaction_source = silver_report_reaction.join(
    report_keys,
    on="report_version_id",
    how="inner",
)

reaction_outcome_code = F.trim(
    F.coalesce(
        F.col("reactionoutcome").cast("string"),
        F.lit(""),
    )
)

fact_report_reaction = (
    reaction_source
    .withColumn(
        "reaction_meddra_pt",
        F.col("reactionmeddrapt"),
    )
    .withColumn(
        "reaction_term_normalized",
        normalize_clinical_term(F.col("reactionmeddrapt")),
    )
    .withColumn(
        "reaction_meddra_version_pt",
        F.col("reactionmeddraversionpt").cast("string"),
    )
    .withColumn(
        "reaction_outcome",
        reaction_outcome_code,
    )
    .withColumn(
        "reaction_outcome_description",
        F.when(
            reaction_outcome_code == "1",
            F.lit("Recovered/resolved"),
        )
        .when(
            reaction_outcome_code == "2",
            F.lit("Recovering/resolving"),
        )
        .when(
            reaction_outcome_code == "3",
            F.lit("Not recovered/not resolved"),
        )
        .when(
            reaction_outcome_code == "4",
            F.lit("Recovered/resolved with sequelae"),
        )
        .when(reaction_outcome_code == "5", F.lit("Fatal"))
        .when(reaction_outcome_code == "6", F.lit("Unknown"))
        .when(
            reaction_outcome_code == "",
            F.lit("Not reported"),
        )
        .otherwise(
            F.concat(
                F.lit("Unknown code: "),
                reaction_outcome_code,
            )
        ),
    )
    .withColumn(
        "reaction_key",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(
                    F.col("reaction_term_normalized"),
                    F.lit("<UNKNOWN>"),
                ),
                F.coalesce(
                    F.col("reaction_meddra_version_pt"),
                    F.lit("<UNKNOWN>"),
                ),
            ),
            256,
        ),
    )
)

REACTION_COLUMNS = [
    "report_version_id",
    "reaction_index",
    "reaction_key",
    "reaction_meddra_pt",
    "reaction_term_normalized",
    "reaction_meddra_version_pt",
    "reaction_outcome",
    "reaction_outcome_description",
    "_source_file",
    "_silver_ingested_at",
]

fact_report_reaction = select_columns(
    fact_report_reaction,
    REACTION_COLUMNS,
    "fact_report_reaction",
)

dim_reaction = (
    fact_report_reaction
    .groupBy("reaction_key")
    .agg(
        F.min("reaction_meddra_pt").alias("reaction_meddra_pt"),
        F.min("reaction_term_normalized").alias(
            "reaction_term_normalized"
        ),
        F.min("reaction_meddra_version_pt").alias(
            "reaction_meddra_version_pt"
        ),
    )
    .select(
        "reaction_key",
        "reaction_meddra_pt",
        "reaction_term_normalized",
        "reaction_meddra_version_pt",
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Add reaction-derived death evidence to fact_report
# ---------------------------------------------------------------------

fatal_outcome_by_report = (
    fact_report_reaction
    .groupBy("report_version_id")
    .agg(
        F.max(
            F.when(
                F.col("reaction_outcome") == "5",
                F.lit(1),
            ).otherwise(F.lit(0))
        )
        .cast("boolean")
        .alias("has_fatal_reaction_outcome")
    )
)

fact_report = (
    fact_report

    # Makes this cell safe to rerun after these columns already exist.
    .drop(
        "has_fatal_reaction_outcome",
        "fatal_outcome_without_death_flag",
        "death_evidence_reconciled",
    )
    .join(
        fatal_outcome_by_report,
        on="report_version_id",
        how="left",
    )
    .withColumn(
        "has_fatal_reaction_outcome",
        F.coalesce(
            F.col("has_fatal_reaction_outcome"),
            F.lit(False),
        ),
    )
    .withColumn(
        "fatal_outcome_without_death_flag",
        F.col("has_fatal_reaction_outcome")
        & ~F.coalesce(
            F.col("involved_death"),
            F.lit(False),
        ),
    )
    .withColumn(
        "death_evidence_reconciled",
        F.coalesce(
            F.col("involved_death"),
            F.lit(False),
        )
        | F.col("has_fatal_reaction_outcome"),
    )
)

REPORT_COLUMNS = [
    "report_version_id",
    "safety_report_id",
    "report_version_number",

    "received_date",
    "received_date_key",
    "receipt_date",
    "receipt_date_key",
    "transmission_date",
    "transmission_date_key",

    "had_follow_up",
    "days_to_latest_information",

    "report_type",
    "occurrence_country",
    "primary_source_country",

    "patient_onset_age",
    "patient_onset_age_unit_code",
    "patient_age_years",
    "patient_age_group_code",
    "reported_age_group",
    "derived_age_group",
    "analysis_age_group",
    "age_group_display",
    "age_group_source",
    "patient_sex_code",
    "patient_weight",

    "is_serious",
    "involved_death",
    "involved_hospitalization",
    "was_life_threatening",
    "involved_disability",
    "involved_congenital_anomaly",
    "involved_other_serious_outcome",

    "has_fatal_reaction_outcome",
    "fatal_outcome_without_death_flag",
    "death_evidence_reconciled",

    "_source_file",
    "_silver_ingested_at",
]

fact_report = select_columns(
    fact_report,
    REPORT_COLUMNS,
    "fact_report",
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Build dim_date
# ---------------------------------------------------------------------

report_dates = (
    fact_report
    .select(
        F.explode(
            F.array(
                "received_date",
                "receipt_date",
                "transmission_date",
            )
        ).alias("date")
    )
    .filter(F.col("date").isNotNull())
)

date_bounds = (
    report_dates
    .agg(
        F.min("date").alias("minimum_date"),
        F.max("date").alias("maximum_date"),
    )
    .first()
)

minimum_date = date_bounds["minimum_date"]
maximum_date = date_bounds["maximum_date"]

if minimum_date is None or maximum_date is None:
    raise ValueError("No valid dates were found for dim_date.")

number_of_days = (maximum_date - minimum_date).days + 1

dim_date = (
    spark.range(number_of_days)
    .select(
        F.date_add(
            F.lit(minimum_date),
            F.col("id").cast("int"),
        ).alias("date")
    )
    .withColumn(
        "date_key",
        F.date_format("date", "yyyyMMdd").cast("int"),
    )
    .withColumn("year", F.year("date"))
    .withColumn("quarter_number", F.quarter("date"))
    .withColumn("month_number", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("week_of_year", F.weekofyear("date"))
    .withColumn("day_of_month", F.dayofmonth("date"))
    .withColumn("day_name", F.date_format("date", "EEEE"))
    .select(
        "date_key",
        "date",
        "year",
        "quarter_number",
        "month_number",
        "month_name",
        "year_month",
        "week_of_year",
        "day_of_month",
        "day_name",
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Pre-write QA
# ---------------------------------------------------------------------

gold_tables = {
    "fact_report": fact_report,
    "fact_report_drug": fact_report_drug,
    "fact_report_reaction": fact_report_reaction,
    "dim_drug": dim_drug,
    "dim_reaction": dim_reaction,
    "dim_date": dim_date,
}

for table, dataframe in gold_tables.items():
    assert_snake_case_columns(dataframe, table)

parent_report_ids = fact_report.select("report_version_id").distinct()

qa_results = {
    "duplicate_fact_report_keys": duplicate_key_count(
        fact_report,
        ["report_version_id"],
    ),
    "duplicate_fact_report_drug_keys": duplicate_key_count(
        fact_report_drug,
        ["report_version_id", "drug_index"],
    ),
    "duplicate_fact_report_reaction_keys": duplicate_key_count(
        fact_report_reaction,
        ["report_version_id", "reaction_index"],
    ),
    "duplicate_dim_drug_keys": duplicate_key_count(
        dim_drug,
        ["drug_key"],
    ),
    "duplicate_dim_reaction_keys": duplicate_key_count(
        dim_reaction,
        ["reaction_key"],
    ),
    "orphan_drug_report_ids": (
        fact_report_drug
        .select("report_version_id")
        .distinct()
        .join(
            parent_report_ids,
            on="report_version_id",
            how="left_anti",
        )
        .count()
    ),
    "orphan_reaction_report_ids": (
        fact_report_reaction
        .select("report_version_id")
        .distinct()
        .join(
            parent_report_ids,
            on="report_version_id",
            how="left_anti",
        )
        .count()
    ),
    "fatal_outcome_without_death_flag": (
        fact_report
        .filter(F.col("fatal_outcome_without_death_flag"))
        .count()
    ),
}

for check_name, check_value in qa_results.items():
    print(f"{check_name}: {check_value}")

critical_checks = [
    "duplicate_fact_report_keys",
    "duplicate_fact_report_drug_keys",
    "duplicate_fact_report_reaction_keys",
    "duplicate_dim_drug_keys",
    "duplicate_dim_reaction_keys",
    "orphan_drug_report_ids",
    "orphan_reaction_report_ids",
]

failed_critical_checks = {
    check_name: qa_results[check_name]
    for check_name in critical_checks
    if qa_results[check_name] != 0
}

if failed_critical_checks:
    raise ValueError(
        "Critical Gold QA checks failed: "
        + str(failed_critical_checks)
    )

reports_without_drug_rows = (
    parent_report_ids
    .join(
        fact_report_drug.select("report_version_id").distinct(),
        on="report_version_id",
        how="left_anti",
    )
    .count()
)

reports_without_reaction_rows = (
    parent_report_ids
    .join(
        fact_report_reaction.select("report_version_id").distinct(),
        on="report_version_id",
        how="left_anti",
    )
    .count()
)

print("reports_without_drug_rows:", reports_without_drug_rows)
print("reports_without_reaction_rows:", reports_without_reaction_rows)

print("\nNormalized-field null/blank audit")
for column_name in [
    "medicinal_product_normalized",
    "active_substance_normalized",
    "drug_indication_normalized",
]:
    null_or_blank_count = (
        fact_report_drug
        .filter(
            F.col(column_name).isNull()
            | (F.trim(F.col(column_name)) == "")
        )
        .count()
    )
    print(f"{column_name}: {null_or_blank_count}")

print("\nDrug-characterization audit")
(
    fact_report_drug
    .groupBy("drug_characterization", "drug_role")
    .count()
    .orderBy("drug_characterization")
    .show(truncate=False)
)

print("\nReaction-outcome audit")
(
    fact_report_reaction
    .groupBy(
        "reaction_outcome",
        "reaction_outcome_description",
    )
    .count()
    .orderBy("reaction_outcome")
    .show(truncate=False)
)

print("\nRemaining indication carets (review, not automatically invalid)")
(
    fact_report_drug
    .filter(
        F.col("drug_indication_normalized").contains("^")
    )
    .groupBy(
        "drug_indication",
        "drug_indication_normalized",
    )
    .count()
    .orderBy(F.desc("count"))
    .show(200, truncate=False)
)


print("\nRemaining reaction carets (review, not automatically invalid)")
(
    fact_report_reaction
    .filter(
        F.col("reaction_term_normalized").contains("^")
    )
    .groupBy(
        "reaction_meddra_pt",
        "reaction_term_normalized",
    )
    .count()
    .orderBy(F.desc("count"))
    .show(200, truncate=False)
)

print("\nFatal-reaction/report-death consistency")
(
    fact_report
    .groupBy(
        "involved_death",
        "has_fatal_reaction_outcome",
        "fatal_outcome_without_death_flag",
        "death_evidence_reconciled",
    )
    .count()
    .orderBy(F.desc("count"))
    .show(truncate=False)
)

print("\nReports with fatal reaction outcomes but no report-level death flag")
(
    fact_report
    .filter(F.col("fatal_outcome_without_death_flag"))
    .select(
        "report_version_id",
        "safety_report_id",
        "report_version_number",
        "involved_death",
        "has_fatal_reaction_outcome",
        "death_evidence_reconciled",
    )
    .show(100, truncate=False)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Write the final managed Gold Delta tables
# ---------------------------------------------------------------------

for table, dataframe in gold_tables.items():
    write_gold_table(dataframe, table)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------
# Reload persisted tables and verify row counts and schemas
# ---------------------------------------------------------------------

persisted_gold_tables = {
    table: spark.table(table_name(GOLD_LAKEHOUSE, table))
    for table in gold_tables
}

for table, in_memory_dataframe in gold_tables.items():
    persisted_dataframe = persisted_gold_tables[table]

    in_memory_count = in_memory_dataframe.count()
    persisted_count = persisted_dataframe.count()

    if in_memory_count != persisted_count:
        raise ValueError(
            f"{table} row-count mismatch: "
            f"in memory={in_memory_count}, persisted={persisted_count}"
        )

    if in_memory_dataframe.columns != persisted_dataframe.columns:
        raise ValueError(
            f"{table} persisted column order/schema names differ "
            "from the final in-memory DataFrame."
        )

    print(
        f"{table}: {persisted_count} rows; "
        f"{len(persisted_dataframe.columns)} columns; verified"
    )

print("\nGold build completed successfully.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Power BI schema migration notes
# 
# This notebook keeps the existing Gold **table names**, but several source columns are now renamed to `snake_case`. A schema refresh can therefore appear to Power BI as old columns being removed and new columns being added.
# 
# Before refreshing the PBIX:
# 
# 1. Save a backup copy.
# 2. Temporarily rename any DAX calculated columns that now collide with physical Gold columns, such as `drug_role` or `age_group_display`.
# 3. Refresh/synchronize the schema without deleting and re-importing the model tables.
# 4. Repoint relationships and visuals to the new physical columns.
# 5. Compare the old DAX columns with the new Gold columns, then remove the old calculated columns.
# 
# Important relationship targets include:
# 
# - `age_sort[age_group]` → `fact_report[age_group_display]`
# - `dim_drug[drug_key]` → `fact_report_drug[drug_key]`
# - `dim_reaction[reaction_key]` → `fact_report_reaction[reaction_key]`
# - `fact_report[report_version_id]` → both child fact tables

