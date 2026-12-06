# PySpark Data Engineering Project

## 1. Project Overview

This project demonstrates an end-to-end data engineering pipeline using **Python, PySpark, and Apache Spark**.

The objective is to build a data processing pipeline that reads raw member data from CSV files, performs data cleansing and quality validations, separates valid and rejected records, and stores the processed datasets in Parquet format.

The project follows practical data engineering development practices and will be extended with additional technologies such as AWS S3, AWS Glue, Athena, Snowflake, and orchestration tools.

## 2. Project Objectives

- Build an end-to-end ETL pipeline using PySpark.
- Read raw CSV datasets.
- Define explicit schemas for incoming data.
- Perform data cleansing and transformations.
- Handle null and invalid values.
- Identify duplicate records.
- Implement data quality validations.
- Separate valid and rejected records.
- Store processed data in Parquet format.
- Maintain a GitHub repository with production-oriented project structure.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Programming language |
| PySpark | Distributed data processing |
| Apache Spark | ETL processing engine |
| Pandas | Supporting data analysis, if needed |
| CSV | Raw input format |
| Parquet | Processed output format |
| VS Code | Development environment |
| Git | Version control |
| GitHub | Source code repository |
| Windows | Local development environment |

## 4. Project Architecture

```text
                RAW DATA
                   |
                   v
             members.csv
                   |
                   v
             PySpark ETL
                   |
          Schema Validation
                   |
                   v
           Data Cleansing
                   |
                   v
         Data Quality Checks
                   |
             +-----+-----+
             |           |
             v           v
        VALID DATA   REJECTED DATA
             |           |
             v           v
          Parquet      Parquet
             |           |
             v           v
       processed/    processed/
        members/      members/
         valid/       rejected/
```

## 5. Repository Structure

```text
pyspark-data-engineering/
│
├── data/
│   ├── raw/
│   │   └── members/
│   │       └── members.csv
│   │
│   └── processed/
│       └── members/
│           ├── valid/
│           └── rejected/
│
├── members_etl.py
├── requirements.txt
├── README.md
├── .gitignore
└── .venv/
```

Note: The `.venv` directory is excluded from GitHub.

## 6. Prerequisites

Install the following software:

1. Python 3.11 or a compatible version supported by your installed PySpark release.
2. Java Development Kit (JDK).
3. Visual Studio Code.
4. Git.
5. Python virtual environment.

Verify installations:

```powershell
python --version
java -version
git --version
```

Verify PySpark:

```powershell
python -c "import pyspark; print(pyspark.__version__)"
```

## 7. Environment Setup

Clone the repository:

```powershell
git clone <YOUR_GITHUB_REPOSITORY_URL>
```

Navigate to the project directory:

```powershell
cd pyspark-data-engineering
```

Create a virtual environment:

```powershell
python -m venv .venv
```

Activate the virtual environment:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
pip install -r requirements.txt
```

## 8. Execute the ETL Pipeline

Run the PySpark ETL script:

```powershell
python .\members_etl.py
```

The pipeline performs the following operations:

1. Initialize Spark session.
2. Read the raw members CSV file.
3. Apply an explicit schema.
4. Clean and transform incoming data.
5. Perform data quality validations.
6. Separate valid and rejected records.
7. Write valid records into Parquet format.
8. Write rejected records into Parquet format.

## 9. Data Quality Validations

The pipeline implements data quality checks such as:

- Null value validation.
- Mandatory field validation.
- Duplicate record validation.
- Data type validation.
- Invalid record identification.
- Rejection reason tracking.

Invalid records are separated from valid records to maintain data quality and provide traceability.

## 10. Output

After successful execution, the output datasets are stored in:

**Valid records:**

```text
data/processed/members/valid/
```

**Rejected records:**

```text
data/processed/members/rejected/
```

Output format: Apache Parquet.

## 11. Verify Output

Check generated files:

```powershell
Get-ChildItem .\data\processed\members\valid -Recurse
```

```powershell
Get-ChildItem .\data\processed\members\rejected -Recurse
```

Expected output includes Parquet part files and Spark success markers.

## 12. Future Enhancements

The project will progressively incorporate additional data engineering technologies.

| Phase | Technology | Implementation |
|---|---|---|
| Phase 1 | Python and PySpark | Local batch ETL |
| Phase 2 | AWS S3 | Cloud data storage |
| Phase 3 | AWS Glue | Managed ETL processing |
| Phase 4 | AWS Athena | Data querying |
| Phase 5 | Apache Iceberg | Lakehouse tables |
| Phase 6 | Apache Kafka | Real-time ingestion |
| Phase 7 | Snowflake | Cloud data warehouse |
| Phase 8 | Databricks | Lakehouse processing |
| Phase 9 | Airflow | Workflow orchestration |
| Phase 10 | CI/CD | Automated deployment |

## 13. Learning Outcomes

Through this project, the following skills will be developed:

- PySpark ETL development.
- Data cleansing and transformation.
- Data quality engineering.
- Distributed data processing.
- Parquet storage optimization.
- Incremental data processing.
- Cloud-based data engineering.
- Production-oriented project development.
- Git and GitHub version control.

## 14. Author

**Data Engineering Portfolio Project**

Technologies: Python | PySpark | Apache Spark | AWS | Snowflake | Databricks

---

*This is an evolving end-to-end data engineering project. New features, technologies, and pipeline enhancements will be added progressively.*
