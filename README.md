# COVID-19 Data Engineering & Analytics with PySpark

## Project Overview

An end-to-end batch ETL pipeline built with Apache Spark and PySpark to process, clean, transform, and analyze historical global COVID-19 data.

The project focuses on data quality, efficient transformations, information-preserving deduplication, KPI calculation, and automated data validation.

## Technologies Used

- Apache Spark / PySpark
- Python
- Spark SQL Functions
- Window Functions
- Parquet
- Jupyter Notebook
- Docker

## Data Source

The project uses the historical COVID-19 dataset provided by [Our World in Data (OWID)](https://github.com/owid/covid-19-data).

| Dataset Property | Value |
|---|---:|
| Original File Size | 93.83 MiB |
| Original Records | 429,435 |
| Original Columns | 67 |
| Selected Columns | 11 |
| Clean Records | 401,502 |
| Countries and Territories in KPI Output | 234 |
| Continents | 6 |

## Pipeline Architecture

```mermaid
flowchart TD
    A[OWID COVID-19 CSV] --> B[Extract - Spark DataFrame]
    B --> C[Data Profiling]
    C --> D[Data Cleansing and Deduplication]
    D --> E[Data Enrichment]
    E --> F[KPI Calculation]
    F --> G[Country KPIs]
    F --> H[Continent KPIs]
    F --> I[Monthly KPIs]
    E --> J[Clean Dataset]
    G --> K[Parquet Storage]
    H --> K
    I --> K
    J --> K
    K --> L[Data Validation and Reconciliation]
```

## ETL Process

### Extract

- Download the source CSV dataset.
- Load data into a Spark DataFrame.
- Inspect the schema, dimensions, and missing values.

### Transform

- Select relevant columns.
- Exclude aggregated geographic records to prevent double counting.
- Detect duplicate country-date keys and conflicting values.
- Merge complementary duplicate records without information loss.
- Create date-based analytical columns.
- Calculate country, continent, and monthly KPIs.

### Load

- Store processed datasets in Parquet format.
- Partition the clean dataset by year.
- Reload and validate the generated datasets.

## Key Performance Indicators (KPIs)

| KPI | Purpose |
|---|---|
| Total Cases | Latest reported cumulative cases |
| Total Deaths | Latest reported cumulative deaths |
| Case Fatality Ratio (CFR) | Reported deaths relative to reported cases |
| Location Count | Number of included countries and territories |
| Monthly Cases | Track monthly reported case activity |
| Monthly Deaths | Track monthly reported deaths |
| Reporting Days | Measure non-null case and death observations |
| Data Completeness (%) | Assess the completeness of available daily records |
| Month-over-Month Change | Measure absolute and percentage changes in monthly cases |

The latest available case and death totals are selected independently, while their reporting dates are preserved for transparency.

Missing values are not automatically replaced with zero.

## Spark Best Practices Applied

- Early filtering and column selection
- Built-in Spark SQL functions instead of Python UDFs
- Broadcast Join for a small dataset
- Window Functions for latest-record selection and trend analysis
- NULL-safe comparisons
- Columnar Parquet storage
- Year-based partitioning
- Automated data validation

## Output Datasets

| Dataset | Granularity | Records |
|---|---|---:|
| clean_data | Country/territory per day | 401,502 |
| country_kpis | Country/territory | 234 |
| continent_kpis | Continent | 6 |
| monthly_kpis | Country/territory per month | 13,433 |

## Data Quality & Validation

| Validation Check | Result |
|---|---|
| Duplicate Key Groups Identified | 1,408 |
| Conflicting Key Groups | 0 |
| Remaining Duplicate Keys | 0 |
| Source Rows with Information Loss | 0 |
| Parquet Row Count Validation | Passed |
| Country-to-Continent Reconciliation | Passed |

All implemented validation checks passed in the saved execution.

## How to Run

Requirements:

- Python 3.11
- PySpark 3.5.0
- Compatible Java runtime
- Jupyter Notebook

Install dependencies:

```bash
pip install pyspark==3.5.0 notebook
```

Start Jupyter:

```bash
jupyter notebook
```

Open the project notebook and execute the cells sequentially.

The pipeline downloads the source dataset and generates four Parquet datasets under `output/covid19/`.

## Limitations

This project uses historical reported COVID-19 data. Missing observations, reporting gaps, and different reporting dates may affect KPI comparisons. The results are intended for data engineering and analytical purposes.

## Future Improvements

- Apache Airflow orchestration
- Incremental data processing
- AWS S3 and Glue integration
- Databricks deployment
- Automated testing and CI/CD
- Power BI visualization

## Author

**Ilhan Polat**

Data Engineering | Python | SQL | Apache Spark | ETL | Cloud Technologies

Developed as part of my Data Engineering training and professional portfolio.
