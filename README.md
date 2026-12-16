# Tokyo 2020 Olympics — Azure End-to-End Data Engineering Project

An end-to-end data engineering learning project based on the [Azure Olympic Data Engineering tutorial](https://youtu.be/IaA9YNlg5hM). The project demonstrates how Olympic datasets can move through an Azure data platform: ingestion into Azure Data Lake Storage Gen2, transformation with Azure Databricks and PySpark, and downstream analytics with Azure Synapse Analytics.

> **Project scope:** The repository contains the Databricks transformation notebook. Azure Data Factory pipelines, storage account configuration, Unity Catalog objects, and Synapse SQL/workspace artifacts were configured in the Azure ecosystem and are not included as source files in this repository.

## Architecture

```text
                  DATA INGESTION                 TRANSFORMATION                 ANALYTICS

  Data Source ──> Azure Data Factory ──> ADLS Gen2 (raw-data)
                                              |
                                              v
                                       Azure Databricks
                                         (PySpark)
                                              |
                                              v
                                    ADLS Gen2 (transformed-data)
                                              |
                                              v
                                    Azure Synapse Analytics
```

### Pipeline stages

1. **Source and ingestion — Azure Data Factory**
   - Orchestrates ingestion of the Olympic datasets.
   - Lands source CSV files in the raw zone of Azure Data Lake Storage Gen2.

2. **Raw storage — Azure Data Lake Storage Gen2**
   - Stores the source datasets in `raw-data/`.
   - The Databricks notebook expects the following files:
     - `athletes.csv`
     - `coaches.csv`
     - `entriesgender.csv`
     - `medals.csv`
     - `teams.csv`

3. **Transformation — Azure Databricks and PySpark**
   - Reads the raw CSV datasets into Spark DataFrames.
   - Applies explicit schemas and numeric data types.
   - Calculates female and male participation ratios by discipline.
   - Identifies countries with the highest gold-medal counts.
   - Writes curated datasets to the transformed zone.

4. **Analytics — Azure Synapse Analytics**
   - Consumes the transformed datasets for analytical querying and reporting.
   - Synapse configuration and SQL artifacts are not part of this repository.

## Technology stack

| Technology | Purpose |
|---|---|
| Azure Data Factory | Data ingestion and orchestration |
| Azure Data Lake Storage Gen2 | Raw and transformed data storage |
| Azure Databricks | Distributed data processing environment |
| Apache Spark / PySpark | DataFrame-based transformations |
| Azure Synapse Analytics | Downstream analytics |
| Python | Notebook programming language |
| Jupyter Notebook (`.ipynb`) | Databricks notebook source format |

## Repository contents

```text
.
├── README.md
└── Tokyo_Olympics_Transformation_Modernized.ipynb
```

The notebook is intended to be imported into an Azure Databricks workspace and run on Databricks compute with access to the configured ADLS Gen2 location.

## Input datasets

The notebook reads these five CSV files from the `raw-data` directory:

| File | Main fields |
|---|---|
| `athletes.csv` | Person name, country, discipline |
| `coaches.csv` | Name, country, discipline, event |
| `entriesgender.csv` | Discipline, female entries, male entries, total |
| `medals.csv` | Rank, country, gold, silver, bronze, total, rank by total |
| `teams.csv` | Team name, discipline, country, event |

The schemas in the notebook reflect the column names and types shown in the original notebook. If your upstream source files have changed, update the schema definitions accordingly.

## Transformations and analysis

The Databricks notebook performs the following work:

- Reads the five raw CSV datasets using explicit Spark schemas rather than schema inference.
- Calculates `Avg_Female` and `Avg_Male` as the female/male participant count divided by the total entries for each discipline.
- Handles zero totals safely when calculating ratios.
- Sorts countries by gold-medal count, with a deterministic country-name tie-breaker.
- Runs basic validation checks on the gender participation dataset.
- Writes the curated datasets to the `transformed-data` directory.

The gender participation output includes the original counts plus the two ratio columns.

## Prerequisites

You need:

- An Azure subscription with access to Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, and (if reproducing the full architecture) Azure Synapse Analytics.
- An Azure Data Lake Storage Gen2 account with hierarchical namespace enabled.
- The five input CSV files staged in the expected `raw-data` directory.
- An Azure Databricks workspace and compute compatible with your workspace's Unity Catalog configuration.
- A Unity Catalog storage credential and external location that grant the notebook's compute identity access to the relevant ADLS Gen2 path.
- Permission to read from the raw directory and write to the transformed directory.

## Configuration and execution

### 1. Configure ADLS Gen2 access

The modernized notebook uses direct `abfss://` paths and assumes that access has already been configured through Unity Catalog.

Ask your Databricks administrator (or configure this if you have the required privileges) to:

1. Create a Unity Catalog storage credential, preferably using an Azure managed identity.
2. Create an external location covering the relevant ADLS Gen2 container/path.
3. Grant the required read and write privileges to the user or group running the notebook.
4. Ensure the Databricks compute uses Unity Catalog-compatible access.

Do not commit client secrets, access keys, SAS tokens, or other credentials to this repository.

### 2. Set the ADLS path

Open `Tokyo_Olympics_Transformation_Modernized.ipynb` in Databricks and update:

```python
ADLS_ROOT = (
    "abfss://<container-name>@<storage-account-name>.dfs.core.windows.net/"
    "tokyo-olympic-data"
)
```

Replace the placeholders with the path covered by your Unity Catalog external location. The notebook expects this structure:

```text
<ADLS_ROOT>/
├── raw-data/
│   ├── athletes.csv
│   ├── coaches.csv
│   ├── entriesgender.csv
│   ├── medals.csv
│   └── teams.csv
└── transformed-data/
```

### 3. Import and run the notebook

1. Import the notebook into your Azure Databricks workspace.
2. Attach it to an appropriate Databricks cluster or compute resource.
3. Confirm the compute has permission to access the Unity Catalog external location.
4. Update `ADLS_ROOT`.
5. Run the notebook cells from top to bottom.

### 4. Choose the output format

The notebook defaults to CSV to remain compatible with the original tutorial's data flow:

```python
OUTPUT_FORMAT = "csv"
```

For analytical workloads, consider Parquet:

```python
OUTPUT_FORMAT = "parquet"
```

Confirm that downstream Synapse objects expect the selected format before changing it.

## Modernization notes

The original notebook used DBFS mounts, service-principal credentials configured in notebook code, inferred CSV schemas, and `repartition(1)` before writing. The modernized notebook makes these changes:

| Original pattern | Updated approach |
|---|---|
| DBFS mount at `/mnt/...` | Unity Catalog external location and direct `abfss://` paths |
| Credentials embedded in notebook configuration | Credentials managed outside the notebook through governed Azure/Databricks identity configuration |
| `inferSchema=True` | Explicit `StructType` schemas |
| Repeated CSV read statements | Reusable `read_csv_dataset()` helper |
| `.show()` assigned to a variable | Keep the DataFrame separate and call `display()` for inspection |
| `repartition(1)` on every output | Let Spark write distributed output part files |
| No explicit zero-total guard | Guard division when calculating participation ratios |
| Original gender DataFrame written | Write the derived gender participation DataFrame |

These changes modernize the notebook's coding and access patterns; they do not mean that every component of the original Azure architecture is obsolete. In particular, DBFS mounts are now a deprecated Databricks pattern, and Unity Catalog external locations are the recommended approach for governed cloud-storage access.

## Important implementation details

- **Output paths:** Spark writes a directory containing one or more part files, not necessarily one CSV file with a fixed filename.
- **Overwrite behavior:** The notebook uses `mode("overwrite")` for each output dataset. Running it again replaces the corresponding output directory.
- **Schemas:** Explicit schemas improve predictability. They must match the actual source CSV headers and data.
- **Data quality:** The included checks are introductory checks, not a complete production data-quality framework.
- **Synapse integration:** The notebook writes the transformed data to ADLS Gen2. The Synapse external tables, views, permissions, and SQL scripts must be configured separately.

## Possible future improvements

- Add Azure Data Factory pipeline definitions or screenshots documenting the ingestion workflow.
- Add a dedicated data-quality layer with configurable rules and failure handling.
- Store curated data as Parquet or Delta Lake where appropriate for the downstream consumers.
- Add incremental ingestion and idempotent processing.
- Add structured logging, metrics, and pipeline monitoring.
- Add Synapse SQL scripts or serverless SQL views for the curated outputs.
- Parameterize paths and environment settings for development, test, and production.

## Acknowledgements

This project was built as a learning exercise based on the [Azure Olympic Data Engineering Project tutorial by Darshil Parmar](https://youtu.be/IaA9YNlg5hM).

The modernized notebook is an updated implementation of the transformation portion, not a claim that the entire Azure pipeline is provisioned by this repository.
