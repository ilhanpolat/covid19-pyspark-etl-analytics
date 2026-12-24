# COVID-19 Data Engineering & Analytics with PySpark

## 1. Project Overview

An end-to-end batch ETL pipeline built with Apache Spark and PySpark to process, clean, transform, and analyze historical global COVID-19 data.

The project focuses on data quality, NULL-safe deduplication, efficient data transformations, analytical KPI calculation, and automated data reconciliation.

## 2. Technologies Used

- Apache Spark / PySpark
- Python
- Spark SQL Functions
- Window Functions
- Parquet
- Jupyter Notebook
- Docker

## 3. Data Source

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

These figures represent the dataset snapshot used during the original project execution.

## 4. Pipeline Architecture

```mermaid
flowchart TD
    A[OWID COVID-19 CSV] --> B[Extract - Spark DataFrame]
    B --> C[Schema Inspection and Data Profiling]
    C --> D[Data Filtering and Cleansing]
    D --> E[Duplicate and Conflict Detection]
    E --> F[NULL-safe Deduplication]
    F --> G[Data Quality Validation]
    G --> H[Data Enrichment]
    H --> I[Country KPIs]
    I --> J[Continent KPIs]
    H --> K[Monthly KPIs and Trends]
    H --> L[Clean Dataset]
    I --> M[Parquet Storage]
    J --> M
    K --> M
    L --> M
    M --> N[Data Validation and Reconciliation]
```

## 5. ETL Process

### Extract

- Download the source CSV dataset.
- Load data into a Spark DataFrame.
- Inspect the schema, dimensions, and missing values.

### Transform

- Select relevant columns.
- Exclude aggregated geographic records to prevent double counting.
- Detect duplicate country-date keys and conflicting values.
- Merge complementary duplicate records without information loss.
- Derive year, month, and year-month columns.
- Calculate country, continent, and monthly KPIs.

### Load

- Write processed datasets in Parquet format.
- Partition the clean dataset by year.
- Reload and validate the generated datasets.

## 6. Key Data Engineering Features

### Data Quality & Validation

- Schema inspection and missing value profiling.
- Composite key uniqueness validation.
- Exact duplicate and conflicting value detection.
- Preservation of missing values instead of automatically replacing them with zero.
- Automated data quality checks using assertions.

### NULL-safe Deduplication

- Composite key based on country code and date.
- Removal of 1,408 extra duplicate rows by merging complementary records.
- Information preservation using `first(ignorenulls=True)`.
- NULL-safe source-to-target comparisons using `eqNullSafe()`.
- Zero remaining duplicate keys and zero information loss in the selected columns.

### Window Functions

- Latest non-null record selection using `row_number()`.
- Month-over-month trend analysis using `lag()`.
- Country-level window partitioning and chronological ordering.
- Calendar-month validation to avoid comparing non-consecutive months.

### Spark Performance Optimization

- Early filtering and column selection.
- Broadcast Join to reduce join-related shuffle.
- Built-in Spark SQL functions instead of Python UDFs.
- Columnar Parquet storage.
- Year-based partitioning to support partition pruning.

### Data Reconciliation

- Source-to-target row count validation.
- Country-to-continent aggregate reconciliation.
- Automated validation of total cases and deaths.
- Assertion-based validation checks.

## 7. Key Performance Indicators (KPIs)

### Country and Continent KPIs

| KPI | Purpose |
|---|---|
| Total Cases | Latest reported cumulative cases |
| Total Deaths | Latest reported cumulative deaths |
| Case Fatality Ratio (CFR) | Reported deaths relative to reported cases |
| Location Count | Number of included countries and territories |
| Last Reported Cases Date | Track case data availability |
| Last Reported Deaths Date | Track death data availability |

### Monthly KPIs

| KPI | Purpose |
|---|---|
| Monthly Cases | Track monthly reported case activity |
| Monthly Deaths | Track monthly reported deaths |
| Case Reporting Days | Count non-null case observations |
| Death Reporting Days | Count non-null death observations |
| Recorded Days | Count available daily records |
| Case Completeness (%) | Assess case data completeness |
| Death Completeness (%) | Assess death data completeness |
| Monthly Cases Change | Measure absolute monthly change |
| Monthly Cases Change (%) | Measure percentage monthly change |

The latest available case and death totals are selected independently, while their reporting dates are preserved for transparency.

Monthly completeness indicators help identify potentially incomplete reporting periods.

## 8. Output Datasets

| Dataset | Granularity | Records |
|---|---|---:|
| clean_data | Country/territory per day | 401,502 |
| country_kpis | Country/territory | 234 |
| continent_kpis | Continent | 6 |
| monthly_kpis | Country/territory per month | 13,433 |

The processed datasets are stored in the following structure:

```text
output/covid19/
├── clean_data/
│   ├── year=2020/
│   ├── year=2021/
│   ├── year=2022/
│   ├── year=2023/
│   └── year=2024/
├── country_kpis/
├── continent_kpis/
└── monthly_kpis/
```

## 9. Data Quality & Validation Results

| Validation Check | Result |
|---|---:|
| Original Records | 429,435 |
| Excluded Aggregate Records | 26,525 |
| Records Before Deduplication | 402,910 |
| Duplicate Key Groups Identified | 1,408 |
| Exact Duplicate Records | 0 |
| Extra Duplicate Rows Removed | 1,408 |
| Conflicting Key Groups | 0 |
| Remaining Duplicate Keys | 0 |
| Source Rows with Information Loss | 0 |
| Final Clean Records | 401,502 |
| Parquet Row Count Validation | Passed |
| Country-to-Continent Reconciliation | Passed |

All implemented validation checks passed in the saved execution.

```text
Deduplication validation passed!
All row count validation checks passed!
Data reconciliation passed!
```

## 10. Repository Structure

```text
covid19-pyspark-etl-analytics/
├── COVID19_PySpark_ETL_and_Analytics.ipynb
├── README.md
├── requirements.txt
└── .gitignore
```

| File | Purpose |
|---|---|
| COVID19_PySpark_ETL_and_Analytics.ipynb | Complete ETL pipeline, explanations, and analytical results |
| README.md | Project documentation |
| requirements.txt | Python dependency management |
| .gitignore | Excludes raw datasets, generated outputs, temporary files, and local configurations |

The `covid-dataset/` and `output/` directories are created automatically during execution and are intentionally excluded from version control.

## 11. Installation & Execution

### Prerequisites

- Python 3.11
- PySpark 3.5.0
- Compatible Java runtime
- Jupyter Notebook
- Internet access for the initial dataset download

### Install Dependencies

Run the following command from the repository root:

```bash
pip install -r requirements.txt
```

### Start Jupyter Notebook

```bash
jupyter notebook
```

Open the following notebook:

```text
COVID19_PySpark_ETL_and_Analytics.ipynb
```

Execute the notebook cells sequentially.

The pipeline automatically:

1. Downloads the source dataset.
2. Performs data profiling, cleansing, and deduplication.
3. Enriches the cleaned data.
4. Calculates country, continent, and monthly KPIs.
5. Generates four Parquet datasets.
6. Performs automated data validation and reconciliation.

## 12. Limitations

This project uses historical reported COVID-19 data rather than real-time observations.

Reporting gaps, missing values, and different reporting dates may affect KPI comparisons. Completeness indicators measure non-null values relative to available daily records.

The calculated case fatality ratio represents reported cumulative deaths relative to reported cumulative cases, not the infection fatality rate.

The original execution results may differ from future runs if the upstream dataset changes.

## 13. Future Improvements

- Apache Airflow orchestration
- Incremental data processing
- AWS S3 and AWS Glue integration
- Databricks deployment
- Automated testing and CI/CD
- Power BI visualization

## 14. Author

**Ilhan Polat**

Data Engineering | Apache Spark | Python | SQL | ETL | Cloud Technologies

Developed as part of my Data Engineering training and professional portfolio.
