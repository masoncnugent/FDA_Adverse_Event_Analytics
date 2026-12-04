# FDA Adverse Event Analytics

**An end-to-end data engineering and business intelligence portfolio project built with Microsoft Fabric, PySpark, Delta Lake, and Power BI.**

This project transforms public, nested FDA adverse-event JSON exports into a version-aware analytical model. A Fabric ingestion pipeline lands source archives in a Bronze Lakehouse; two PySpark notebooks validate and normalize the records into Silver tables, then build Gold fact and dimension tables for an interactive Power BI report.

Rather than flattening everything into one table, the implementation preserves report, drug, and reaction grains; tracks report versions; standardizes selected fields; and checks relationships and data quality before writing curated Delta tables.

**Technology:** Microsoft Fabric Data Factory · OneLake / Lakehouse · Python / PySpark · Delta Lake · Power BI · DAX · Git / GitHub

**Delivered artifacts:** 2 transformation notebooks · 3 managed Silver tables · 6 managed Gold tables · 3 Power BI report pages (**Overview**, **Drugs**, **Reactions**)

![FAERS Power BI report overview](assets/screenshots/powerbi-overview.png)

*Power BI overview showing reported outcomes, demographic groupings, and a date-based trend. Screenshot to be added.*

> [!IMPORTANT]
> **Interpretation and safety:** FAERS/openFDA consists of spontaneous adverse-event reports. Reports may be incomplete, duplicated or revised, affected by reporting bias, and missing information about how many patients used a drug. A report involving a drug and an event **does not establish that the drug caused the event**. Counts, percentages, and apparent patterns shown here are exploratory descriptions of *reported records*, not incidence estimates or comparative safety conclusions. This project is a technical portfolio, not a validated clinical or pharmacovigilance decision system.

## Contents

1. [Problem and solution](#1-problem-and-solution)
2. [System architecture](#2-system-architecture)
3. [Data ingestion and Bronze](#3-data-ingestion-and-bronze)
4. [Silver: parsing and normalization](#4-silver-parsing-and-normalization)
5. [Gold: analytical model](#5-gold-analytical-model)
6. [Power BI report](#6-power-bi-report)
7. [Quality assurance and engineering decisions](#7-quality-assurance-and-engineering-decisions)
8. [Results and project scope](#8-results-and-project-scope)
9. [Repository structure](#9-repository-structure)
10. [Reproducing the workflow](#10-reproducing-the-workflow)
11. [Limitations and future improvements](#11-limitations-and-future-improvements)
12. [References](#12-references)

## 1. Problem and solution

### The problem

FDA adverse-event exports are not ready for direct relational analysis. Each JSON document contains an array of reports; individual reports contain nested patient information and separate, repeating arrays of drugs and reactions. A report can also have multiple versions. Naively exploding both drug and reaction arrays into a single table would create a many-to-many multiplication of rows and make counts misleading.

The underlying records also contain optional fields, coded values, differing date formats, inconsistent drug naming, and potentially conflicting indicators of fatal outcomes. A useful analytical model therefore needs explicit grains, stable keys, controlled transformations, and checks that catch accidental duplication or broken references.

### The solution

I implemented a layered workflow to:

- **Ingest:** land compressed openFDA drug-event export files in a Fabric Bronze Lakehouse via a Fabric Data Pipeline.
- **Preserve and trace:** retain raw archives and carry source-file lineage into downstream records.
- **Normalize:** validate and extract JSON, flatten report-level attributes, and separately expand drug and reaction arrays into three Silver Delta tables.
- **Model:** build three Gold fact tables, two descriptive dimensions, and a date dimension using consistent `snake_case` columns.
- **Validate:** check key uniqueness, parent/child integrity, expected exploded-row counts, and persisted schemas.
- **Explore:** provide a three-page Power BI report for reported outcomes, drugs, and reactions.

### Skills demonstrated

| Area | Implementation |
|---|---|
| Orchestration | Fabric Data Pipeline for openFDA bulk ingestion, with pipeline source definitions maintained through Fabric Git integration |
| Data processing | PySpark reading nested, multiline JSON and expanding arrays with `explode` / `posexplode` |
| Storage | Three Fabric Lakehouses organized around Bronze, Silver, and Gold data responsibilities |
| Data modeling | Version-aware parent and child fact grains, SHA-256-based drug/reaction dimension keys, calendar dimension |
| Data quality | Fail-fast duplicate/orphan checks, schema contracts, record-count reconciliation, post-write verification |
| Analytics | Power BI semantic model with outcome, drug, reaction, demographic, and time-based views |

## 2. System architecture

<p align="center">
  <img
    src="assets/diagrams/architecture.png"
    alt="FAERS end-to-end architecture diagram"
    width="380"
  />
</p>

*Architecture diagram to be added. Show source ZIP partitions → Fabric ingestion → Bronze ZIP storage → notebook extraction/staging → Silver Delta tables → Gold Delta tables → Power BI.*

**Logical data flow:**

```text
openFDA drug/event bulk export manifest + ZIP archives
                       |
                       v
           Fabric Data Pipeline
                       |
                       v
  lh_faers_bronze / Files / bronze / openfda / drug / event
             (source .json.zip files)
                       |
                       v
        nb_bronze_to_silver (PySpark)
       ZIP validation + isolated extraction
       parse JSON / explode nested arrays
                       |
                       v
       lh_faers_silver (Delta tables)
        faers_report
        faers_report_drug
        faers_report_reaction
                       |
                       v
         nb_silver_to_gold (PySpark)
      standardize / derive / model / QA
                       |
                       v
        lh_faers_gold (Delta tables)
       fact_report       dim_drug
       fact_report_drug  dim_reaction
       fact_report_reaction  dim_date
                       |
                       v
          Power BI semantic model
                       |
                       v
      Overview | Drugs | Reactions report
```

The two notebooks are designed to run **in sequence**, after the required Bronze archives are available. The supplied notebook code establishes that dependency; whether the notebooks are currently invoked automatically by the ingestion pipeline must be checked against the separate pipeline definition.

### Fabric pipeline

![Fabric pipeline canvas](assets/screenshots/fabric-pipeline.png)

*Pipeline canvas screenshot to be added.*

The `pl_faers_ingestion` pipeline is the ingestion portion of the system. The exported Fabric Data Pipeline definition is the source of truth for its exact activities, expressions, dependencies, and retries. The Bronze-to-Silver notebook separately discovers the `.json.zip` archives present in the Bronze destination, allowing the transformation logic to operate on the files actually staged there rather than relying on a manually assembled list of JSON files.

The pipeline's Git-synchronized files can be inspected under [`fabric/pipelines/`](fabric/pipelines/). The exported `pipeline-content.json` should be reviewed for connector- or environment-specific details before reuse.

## 3. Data ingestion and Bronze

**Source:** [openFDA bulk data downloads](https://open.fda.gov/data/downloads/), particularly `drug/event` (human drug adverse events). An included FDA download manifest is dated **August 4, 2026** and identifies the drug-event export snapshot as **August 3, 2026**.

The manifest describes a broader public source catalog, not a measured count of records ingested in this project. That snapshot lists **1,767 downloadable `drug/event` partitions and 20,692,690 source records**. These are **manifest totals, not this project's processed-row counts**; ingestion can select a smaller subset, and exported reports can later be updated.

### Landing and extraction

The Bronze Lakehouse contains downloaded `.json.zip` archives beneath the logical source path:

```text
Files/bronze/openfda/drug/event/
```

The Bronze-to-Silver notebook then:

1. Recursively discovers matching `.json.zip` archives in the Bronze Lakehouse using Fabric filesystem utilities.
2. Recreates a dedicated staging area in the **Silver** Lakehouse and copies the Bronze ZIP files into it.
3. Creates collision-resistant staged ZIP filenames using a short SHA-1 hash of each source path.
4. Tests archive integrity and rejects ZIP members that attempt path traversal before extracting JSON.
5. Recursively reads the extracted **multiline JSON** in Spark and expands the top-level `results` array into report rows.
6. Captures `_source_file` and a UTC `_silver_ingested_at` timestamp for lineage and auditing.

The staging directories are recreated for each run; they are **temporary working storage**, while the raw ZIP archives remain the separate Bronze source. Both Silver and Gold managed tables are written using Delta `overwrite` with schema overwrite, so this implementation is a **full-rebuild workflow**, not a documented incremental merge/upsert implementation.

![Bronze Lakehouse files and export partitions](assets/screenshots/bronze-files.png)

*Bronze storage screenshot to be added; ideally show source-period/export-date folders and downloaded ZIPs.*

**Design rationale:** preserving the original archives makes it possible to inspect source documents and rerun transformations, while retaining source-file paths downstream helps trace suspicious records back to their input files.

## 4. Silver: parsing and normalization

The Bronze-to-Silver notebook uses PySpark to create three managed Delta tables, each with a deliberately different grain:

| Silver table | Grain | Important transformations |
|---|---|---|
| `faers_report` | One row per `report_version_id` | Report identifiers, seriousness codes, patient demographics, parsed dates, source lineage |
| `faers_report_drug` | One row per `report_version_id` + `drug_index` | Positional explosion of `patient.drug`; drug name, role, indication, route, dosage, active substance |
| `faers_report_reaction` | One row per `report_version_id` + `reaction_index` | Positional explosion of `patient.reaction`; MedDRA preferred term, MedDRA version, reaction outcome |

### Report identity and versioning

In the source data, `safetyreportid` identifies the underlying safety report, while `safetyreportversion` identifies a particular version of that report. The pipeline creates a stable composite key:

```python
report_version_id = safetyreportid + "|" + safetyreportversion
```

The implementation only constructs this key when both source values are populated. This allows the model to **retain distinct report versions** without confusing multiple versions with accidental duplicate rows. It does **not** automatically collapse all versions into only the latest report: Gold `fact_report` remains at the **report-version** grain. Consequently, report-version counts should not be labeled as counts of unique underlying safety reports or patients.

The indexed drug and reaction rows use `posexplode`, preserving the ordinal `drug_index` or `reaction_index` within each report version. These are essential for identifying distinct child rows without inventing a cross-product between every drug and reaction in a report.

### Handling incomplete and nested records

- Required structural elements such as `safetyreportid`, `safetyreportversion`, `patient`, and the nested drug/reaction arrays are checked explicitly.
- Other report fields are selected through helpers that substitute **typed nulls** when optional fields are absent from the inferred schema.
- Selected expected drug and reaction columns are added as nullable strings if missing; the broader drug fields are preserved where available.
- Source strings remain largely compatible with openFDA conventions in Silver, while consistently named and interpreted fields are created in Gold.
- Date strings in `yyyyMMdd` form are parsed into `receipt_date`, `received_date`, and `transmission_date`.

![Silver tables or example parsed records](assets/screenshots/silver-tables.png)

*Silver-table screenshot to be added.*

## 5. Gold: analytical model

The Silver-to-Gold notebook builds six managed Delta tables for analytical use:

![Gold model / Power BI relationships](assets/diagrams/star-schema.png)

*Star-schema or Power BI model screenshot to be added. Label fact grains and relationship keys.*

| Gold table | Type | Grain / purpose |
|---|---|---|
| `fact_report` | Fact | One report **version** (`report_version_id`); dates, demographics, seriousness flags, and derived outcome indicators |
| `fact_report_drug` | Fact | One drug occurrence per report version and `drug_index`; drug role, indications, administration details |
| `fact_report_reaction` | Fact | One reaction occurrence per report version and `reaction_index`; MedDRA term and coded outcome |
| `dim_drug` | Dimension | One `drug_key` for a normalized medicinal-product / active-substance combination |
| `dim_reaction` | Dimension | One `reaction_key` for a normalized reaction term / MedDRA version combination |
| `dim_date` | Dimension | One calendar day between the earliest and latest non-null report-related dates |

### Identifiers and dimensional keys

The key relationships intended by the notebook are:

```text
fact_report.report_version_id
    |-- fact_report_drug.report_version_id
    `-- fact_report_reaction.report_version_id

fact_report_drug.drug_key -> dim_drug.drug_key
fact_report_reaction.reaction_key -> dim_reaction.reaction_key

fact_report.{received_date_key, receipt_date_key,
             transmission_date_key} -> dim_date.date_key
```

The two child facts both relate to the parent report fact; the diagram above should **not** be read as a direct drug-to-reaction pairing. The actual Power BI relationship directions, active date relationship, and any calculation-group behavior should be taken from the semantic model.

`drug_key` is a SHA-256 hash of normalized medicinal-product and active-substance values, with an explicit placeholder for missing elements. `reaction_key` is a SHA-256 hash of normalized reaction term and MedDRA version. This avoids using display text alone as the relationship key and makes the keys deterministic across rebuilds.

### Standardization and derived fields

- **Naming:** all published Gold columns are validated against a `snake_case` naming convention. A separate `gold_column_rename_map.csv` supplied with the project documents changes from older source-facing names to published names.
- **Drug text:** trims whitespace, collapses repeated internal spaces, and converts selected fields to uppercase. Indication text receives narrowly targeted corrections for apostrophe-like caret artifacts without replacing genuine mathematical caret notation.
- **Drug role:** maps source `drugcharacterization` codes to *Suspect*, *Concomitant*, *Interacting*, or *Unknown*.
- **Reaction outcomes:** maps the source reaction-outcome codes into readable categories, including *Fatal* for code `5`.
- **Ages:** converts reported age units (decades, years, months, weeks, days, hours) into approximate years; derives an age group when possible and otherwise falls back to the source age-group code. The model retains an `age_group_source` field to indicate the origin of the classification.
- **Dates and follow-ups:** creates integer `yyyyMMdd` keys, `had_follow_up` from version number greater than one, and `days_to_latest_information` from receipt and received dates. The calendar dimension covers the complete observed minimum-to-maximum date range.

### Reconciling death indicators

The source contains multiple *different* concepts of a fatal outcome. The report-level `seriousnessdeath` flag and a reaction-level `reactionoutcome` of `5` do not always agree. Rather than overwriting either source, the model exposes both and adds explicit derived indicators:

| Gold `fact_report` column | Logic |
|---|---|
| `involved_death` | `seriousnessdeath == "1"` at the report level |
| `has_fatal_reaction_outcome` | At least one reaction belonging to the report version has `reaction_outcome == "5"` |
| `fatal_outcome_without_death_flag` | A fatal reaction outcome is present, but the report-level death flag is false |
| `death_evidence_reconciled` | `involved_death OR has_fatal_reaction_outcome` |

`death_evidence_reconciled` is an **exploratory combined indicator**, not a clinical adjudication of cause of death or proof of drug causality. Preserving the disagreement separately makes the data-quality issue auditable.

![Death-indicator reconciliation](assets/screenshots/data-quality1.png)
![Death-indicator reconciliation](assets/screenshots/data-quality2.png)

*Screenshot to be added: show the derived flags and the source-data disagreement they reveal.*

## 6. Power BI report

The supplied Power BI report contains **three pages**, providing multiple views over the report-version, drug, and reaction model. It uses measures for report counts and outcome-oriented metrics alongside age-group, drug-role, report-outcome, and date-role controls.

### Overview

![Overview report page](assets/screenshots/powerbi-page-1.png)

The Overview page presents summary cards for reported outcomes (including serious reports, death, hospitalization, and follow-up categories), an age-group bar chart, and a monthly line chart segmented by report-outcome group. A date-role selector permits a date-oriented view of the reporting history. These are **counts or proportions of records in the selected reporting context**, not population-level adverse-event rates.

### Drugs

![Drugs report page](assets/screenshots/powerbi-overview.png)

The Drugs page provides a ranked drug chart and a detail table using normalized medicinal-product names. The report includes measures for drug-related report-version counts and outcome-specific counts/rates, with filters for **age group**, **drug role** (for example, suspect versus concomitant), and **report outcome**. It supports exploration of which drugs occur in the selected FAERS records; the co-occurrence of a drug and an outcome **must not be interpreted as causation**.

### Reactions

![Reactions report page](assets/screenshots/powerbi-page-3.png)

The Reactions page provides a ranked chart and detail table of normalized MedDRA reaction terms. Measures include report counts containing a reaction and outcome-specific counts/rates, with age-group, drug-role, and report-outcome filtering. These visuals help explore **what reactions were reported** and how their associated records are distributed across the selected categories.

**Semantic-model note:** The `.pbix` includes reporting objects such as outcome-group and date-role controls in addition to the six Gold Delta tables. The Power BI file is the authority for the final DAX measure definitions and active relationship configuration; this README describes the reporting intent rather than asserting independently validated calculation results.

## 7. Quality assurance and engineering decisions

Quality checks are embedded in both transformation notebooks rather than performed solely by visual inspection.

### Bronze → Silver checks

Before writing the Silver tables, the notebook tests:

- Non-null and **unique report-version keys**.
- Unique `(report_version_id, drug_index)` and `(report_version_id, reaction_index)` child keys.
- No child report-version IDs lacking a corresponding parent report row.
- Drug and reaction row counts matching the number of entries in the nested source arrays.
- Presence of the columns needed by the downstream Gold notebook.

A nonzero result for a critical check raises an error rather than silently publishing inconsistent tables. The notebook also **reports** date parse failures and reports without drugs/reactions for review; these diagnostics are not all hard failure conditions.

### Silver → Gold checks

The Gold notebook independently checks:

- Uniqueness of all fact grains and the drug/reaction dimension keys.
- No orphaned drug or reaction report versions.
- Gold column names conform to `snake_case`.
- Counts of records where reaction-level fatal outcomes disagree with the report-level death flag.
- Blank or null normalized drug fields, source drug-role distributions, reaction-outcome distributions, and remaining caret characters in indications.

The structural/key checks fail the build if they do not pass. The exploratory text/outcome audits are displayed for inspection rather than automatically treated as bad data.

### Post-write verification

Both notebooks write **managed Delta tables** using overwrite semantics, reload the persisted tables, and compare the persisted **row counts and column names/order** with their in-memory DataFrames. This checks that the stored outputs match the model just built.

### Notable engineering decisions

1. **Separate facts instead of a single flattened report.** Maintaining report, drug, and reaction grains avoids multiplying drug and reaction rows when a report contains several of each.
2. **Retain report versions.** The composite key makes version history explicit; downstream measures must distinguish report versions from distinct safety reports when appropriate.
3. **Preserve lineage and raw fields.** Source-file location and timestamps make troubleshooting possible, while named Gold fields improve analytical usability.
4. **Make mismatches observable.** The fatal-outcome reconciliation keeps the original signals and exposes their disagreement instead of silently replacing one with the other.
5. **Validate risky input handling.** Archive integrity checks and path-traversal protection are included before extracting downloaded ZIP files.

![Example validation output](assets/screenshots/validation-output.png)

*Screenshot to be added: show an actual notebook validation output or a table containing key checks.*

## 8. Results and project scope

### Verified from the supplied project artifacts

| Item | Value | Evidence in the project |
|---|---:|---|
| Fabric transformation notebooks | **2** | Bronze → Silver and Silver → Gold notebook exports |
| Silver managed Delta tables | **3** | `faers_report`, `faers_report_drug`, `faers_report_reaction` |
| Gold managed Delta tables | **6** | `fact_report`, `fact_report_drug`, `fact_report_reaction`, `dim_drug`, `dim_reaction`, `dim_date` |
| Power BI report pages | **3** | `Overview`, `Drugs`, `Reactions` in supplied PBIX |
| openFDA drug-event manifest snapshot | **2026-08-03** | Manifest dated 2026-08-04 |
| Partitions *listed in that manifest* | **1,767** | FDA source catalog; **not** confirmed processed |
| Report records *listed in that manifest* | **20,692,690** | FDA source catalog; **not** confirmed processed |

### Runtime metrics

The uploaded notebook exports contain **code but no saved execution outputs**. Therefore, this README does **not** claim specific processed-row counts, successful validation totals, or measured pipeline runtimes that the files cannot substantiate. The notebooks print those metrics when executed:

| Useful metric | Where to obtain it |
|---|---|
| Number of Bronze ZIPs and extracted JSON files | `nb_bronze_to_silver` output from the staging/extraction cell |
| Ingested report-version rows | `nb_bronze_to_silver` report explosion output |
| Silver report, drug, and reaction row counts | Bronze → Silver notebook's Silver table count output |
| Gold table row counts | Silver → Gold notebook's persisted-table verification output |
| Duplicate, orphan, and reconciliation counts | Notebook QA logs |
| Ingestion run duration and result | Fabric Data Pipeline run history |

*Add actual measured values here after running the project and retaining the results; do not substitute the FDA manifest's global totals for processed data.*

## 9. Repository structure

The Fabric workspace is connected to GitHub. Git integration creates **Fabric item folders** with suffixes such as `.Notebook`, `.DataPipeline`, `.Lakehouse`, `.Report`, and `.SemanticModel`; they are source-controlled definitions, not redundant screenshots.

```text
FDA_Adverse_Event_Analytics/
├── README.md
├── fabric/
│   ├── pipelines/
│   │   └── [pipeline name].DataPipeline/
│   │       ├── .platform
│   │       └── pipeline-content.json
│   ├── notebooks/
│   │   ├── nb_bronze_to_silver.Notebook/
│   │   │   ├── .platform
│   │   │   └── notebook-content.py
│   │   └── nb_silver_to_gold.Notebook/
│   │       ├── .platform
│   │       └── notebook-content.py
│   ├── lakehouses/
│   │   └── [Bronze/Silver/Gold Lakehouse definitions]
│   └── semanticmodel/
│       ├── faers_analytics.Report/
│       └── faers_analytics.SemanticModel/
└── assets/
    ├── screenshots/       # README images to add
    └── diagrams/          # README diagrams to add
```

The layout above reflects the intended workspace/Git organization shown during development; the exact generated folder names should be taken from the current repository. Additional documentation and a source-field rename map may be placed in `docs/` if included in the published repository.

### Notebook guide

| Fabric notebook | Purpose | Input → output |
|---|---|---|
| [`nb_bronze_to_silver`](fabric/notebooks/nb_bronze_to_silver.Notebook/) | Copies and validates Bronze ZIPs, extracts JSON, builds report/drug/reaction tables, runs integrity checks | Bronze `.json.zip` files → 3 Silver Delta tables |
| [`nb_silver_to_gold`](fabric/notebooks/nb_silver_to_gold.Notebook/) | Standardizes fields, builds report/drug/reaction facts and dimensions, derives outcome flags, runs QA | 3 Silver Delta tables → 6 Gold Delta tables |

The synchronized `.Notebook/notebook-content.py` files are the Fabric-managed source representation. Separate `.ipynb` exports are **optional** for portability and should not be treated as a second independent source of truth unless kept in sync.

## 10. Reproducing the workflow

### Prerequisites

- A Microsoft Fabric workspace with an appropriate active capacity and permission to run Data Pipelines and Spark notebooks.
- Three Lakehouses named `lh_faers_bronze`, `lh_faers_silver`, and `lh_faers_gold`, or appropriate modifications to notebook paths/table references.
- Access to public openFDA drug-event ZIP downloads.
- The Fabric pipeline definition, two notebooks, and a compatible Power BI semantic model/report.

### Sequence

1. **Prepare the workspace.** Create or import the three Lakehouses. Attach `lh_faers_silver` as the **default Lakehouse** for `nb_bronze_to_silver` (required by the local staging/extraction path). Ensure `nb_silver_to_gold` can access the Silver tables and Gold output Lakehouse.
2. **Configure ingestion.** Review the synchronized pipeline definition under `fabric/pipelines/`; update Fabric connections, parameters, destination paths, and environment-specific references for your workspace. Select the desired subset of public `drug/event` files in accordance with the pipeline's actual configuration.
3. **Ingest raw archives.** Run the ingestion pipeline to land `.json.zip` files beneath the Bronze `Files/bronze/openfda/drug/event` path. Confirm the files exist before continuing.
4. **Build Silver.** Run `nb_bronze_to_silver` top to bottom. It recreates staging, copies and extracts ZIPs, parses reports, builds three Delta tables, and stops on critical integrity failures.
5. **Build Gold.** Run `nb_silver_to_gold` after Silver succeeds. It creates the three facts and three dimensions and validates them before and after persistence.
6. **Review the Power BI model.** Open or connect the supplied report/semantic-model definitions to the Gold tables. If schema changes have occurred, update mappings and relationships; the Gold notebook includes notes about migrating earlier column names.
7. **Verify the result.** Check notebook output for row counts, duplicate/orphan tests, and post-write verification. Review the Power BI pages for expected behavior with filters and measures.

The notebooks contain environment-specific Fabric workspace/Lakehouse references and are **not a turnkey local-Python application**. Reproduction outside the original workspace requires adapting those connections. No private credentials or access tokens should be committed to this repository.

## 11. Limitations and future improvements

### Current limitations

- **Reporting bias and no denominator:** FAERS is a spontaneous-reporting source, so apparent changes or differences in reporting counts cannot establish incidence, causality, or relative safety.
- **Report-version semantics:** the model retains versions and does not currently document a production-ready latest-version-only cohort. Any count labeled “unique reports” needs an explicit `safety_report_id` deduplication policy.
- **Drug-name standardization:** uppercase/whitespace normalization plus active-substance pairing reduces textual inconsistency but is **not** a complete mapping to standardized drug identifiers, products, ingredients, or RxNorm concepts.
- **Full rebuilds:** the notebook transformations reset staging and overwrite managed tables rather than implementing incremental updates, change-data capture, or merge-based history management.
- **Validation coverage:** uniqueness, lineage, grain, and basic schema checks are implemented, but there is no evidence in the uploaded exports of a comprehensive automated test suite or independently validated source-to-report reconciliation.
- **Deployment and reproducibility:** the exported pipeline, Fabric notebooks, and Power BI semantic model may need workspace-specific configuration to run in a new tenant.

### Possible next improvements

- Add a documented **latest-version reporting view** while retaining complete history for auditability.
- Add automated partition selection, checkpoints, and idempotent incremental loads.
- Expand unit/integration tests with small synthetic FAERS samples and expected output counts.
- Add stronger standard drug-identity mapping and quality reports for missing or ambiguous fields.
- Publish independently verified pipeline-performance metrics and a reproducible validation summary.
- Add deployment documentation or CI/CD checks for synchronized Fabric definitions.

## 12. References

- [FDA Adverse Event Reporting System (FAERS)](https://www.fda.gov/drugs/surveillance/fdas-adverse-event-reporting-system-faers)
- [openFDA drug adverse events API documentation](https://open.fda.gov/apis/drug/event/)
- [openFDA bulk downloads](https://open.fda.gov/data/downloads/)
- [Microsoft Fabric documentation](https://learn.microsoft.com/en-us/fabric/)

---

**Author:** Mason Nugent  
**Repository:** [FDA_Adverse_Event_Analytics](https://github.com/masoncnugent/FDA_Adverse_Event_Analytics)

