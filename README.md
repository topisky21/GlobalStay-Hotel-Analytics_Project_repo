# GlobalStay Hotel Analytics – End-to-End Data Engineering Platform

## Project Overview

GlobalStay Hotel Analytics is an end-to-end data engineering project built using Microsoft Fabric. It demonstrates how daily operational data from a multi-hotel business can be ingested, processed, validated, transformed and prepared for business intelligence reporting.

The platform processes hotel operational and financial data across five source domains:

- Room performance
- Food and Beverage (F&B)
- Daily budgets
- Sales performance
- Operating expenses

The solution implements a Medallion Architecture (Bronze, Silver and Gold), PySpark transformations, Delta Lake incremental loading, data quality controls, pipeline orchestration and dimensional modelling in Microsoft Fabric Warehouse.

The project uses synthetic hotel data and is designed to demonstrate practical data engineering skills and cloud data platform architecture.

## Business Scenario

GlobalStay operates five hotels across the United Kingdom.

Management needs a centralised analytics platform to monitor:

- Room occupancy and room revenue.
- Average Daily Rate (ADR).
- Revenue per Available Room (RevPAR).
- Food and Beverage revenue and profitability.
- Actual expenditure against budget.
- Sales performance across business segments.
- Operational costs across departments.
- Hotel-level financial and operational performance.

The objective is to build a reliable data platform that reduces manual data preparation, supports incremental data processing and provides consistent, analytics-ready datasets.

---

## Architecture

The platform follows a Medallion Architecture using Microsoft Fabric.

### High-Level Architecture

```text
          DAILY HOTEL CSV FILES
                    |
                    v
          MICROSOFT FABRIC
                    |
                    v
          BRONZE LAKEHOUSE
          LH_Hotel_Bronze
          - Raw CSV files
          - Date-based folders
          - Source file discovery
                    |
                    v
          INCREMENTAL PROCESSING
          - File discovery
          - Change detection
          - Control table
          - Pending file selection
                    |
                    v
          PYSPARK TRANSFORMATIONS
          - Data cleansing
          - Deduplication
          - Date standardisation
          - Data quality validation
          - Delta MERGE
                    |
                    v
          SILVER LAKEHOUSE
          LH_Hotel_Silver
          - Cleaned datasets
          - Validated records
          - Incrementally updated tables
                    |
                    v
          GOLD LAKEHOUSE
          LH_Hotel_Gold
          - Business-ready datasets
          - Derived KPIs
          - Enriched data
                    |
                    v
          FABRIC WAREHOUSE
          WH_Hotel_Analytics
          - Dimension tables
          - Fact tables
          - Star schema
                    |
                    v
          POWER BI ANALYTICS
          - Hotel performance
          - Revenue analysis
          - Budget variance
          - Operational reporting
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Microsoft Fabric | Unified analytics platform |
| Fabric Lakehouse | Bronze, Silver and Gold storage |
| PySpark | Data processing and transformation |
| Python | Processing logic and orchestration support |
| Delta Lake | Transactional storage and incremental MERGE operations |
| Fabric Data Factory | Pipeline orchestration |
| Fabric Warehouse | Dimensional data modelling |
| T-SQL | Warehouse development and validation |
| Power BI | Business intelligence and reporting layer |
| GitHub | Source control and project documentation |

---

# 1. Data Ingestion – Bronze Layer

Created a Bronze Lakehouse named `LH_Hotel_Bronze`.

Daily source files were organised into date-based folders using the ISO date format (`YYYY-MM-DD`).

### Folder Structure

```text
LH_Hotel_Bronze/
└── Files/
    └── incoming/
        ├── reference/
        │   └── hotel_master.csv
        │
        └── daily/
            ├── 2025-11-17/
            │   ├── daily_rooms.csv
            │   ├── daily_fb.csv
            │   ├── daily_budget.csv
            │   ├── sales.csv
            │   └── expenses.csv
            │
            ├── 2025-11-18/
            │   ├── daily_rooms.csv
            │   ├── daily_fb.csv
            │   ├── daily_budget.csv
            │   ├── sales.csv
            │   └── expenses.csv
            │
            └── ...
```

The ingestion framework was designed to identify source files by their folder dates and filenames.

### Source Datasets

| Source | Description | Grain |
|---|---|---|
| Rooms | Daily hotel room performance | Hotel + BusinessDate |
| F&B | Daily food and beverage performance | Hotel + BusinessDate |
| Budget | Daily room and F&B budgets | Hotel + BusinessDate |
| Sales | Revenue by sales segment | Hotel + BusinessDate + Segment |
| Expenses | Individual operating expense records | Individual expense record |

The original source files were retained in Bronze to preserve raw data for downstream processing.

---

# 2. Data Transformation – Silver Layer

Created `LH_Hotel_Silver` to store cleansed and validated datasets.

Separate PySpark notebooks were developed for each source.

### Transformation Notebooks

| Notebook | Responsibility |
|---|---|
| NB_Hotel_Rooms_Silver_Cleansing | Room data cleansing and validation |
| NB_Hotel_FB_Silver_Cleansing | F&B data cleansing and validation |
| NB_Hotel_Budget_Silver_Cleansing | Budget data cleansing and validation |
| NB_Hotel_Sales_Silver_Cleansing | Sales data cleansing and validation |
| NB_Hotel_Expenses_Silver_Cleansing | Expense data cleansing and validation |

### Data Quality Rules

Implemented validation rules covering:

- Duplicate record detection and removal.
- Missing hotel identifiers.
- Missing business dates.
- Missing critical financial values.
- Negative revenue and expenditure values.
- Invalid room occupancy values.
- Standardisation of inconsistent date formats.
- Validation of hotel and business keys.
- Identification of records requiring further investigation.

### Data Quality Classification

Records were classified using two statuses:

**VALID**
- Records passing the defined validation rules.

**REVIEW_REQUIRED**
- Records containing missing or invalid critical values, or failing business validation rules.

Rather than automatically replacing missing financial values with zero, the framework preserves missing values and flags them for investigation.

This prevents misleading financial reporting.

### Silver Tables

```text
silver_daily_rooms
silver_daily_fb
silver_daily_budget
silver_daily_sales
silver_daily_expenses
```

---

# 3. Incremental Data Loading

Implemented a file-level incremental processing framework to avoid repeatedly processing unchanged source files.

### Control Table

Created `control_file_processing` in the Bronze Lakehouse.

The control table tracks:

| Column | Description |
|---|---|
| SourceFilePath | Full source file location |
| BusinessDate | Business date associated with the file |
| SourceType | Source category |
| FileSizeBytes | Source file size |
| LastModified | Last modification timestamp |
| ProcessingStatus | Current processing state |
| ProcessedAt | Processing completion timestamp |
| ErrorMessage | Processing error details |

### Processing Statuses

- `PENDING`
- `SUCCESS`
- `FAILED` (reserved for failure handling)

### Incremental Processing Workflow

1. Discover date-based source folders.
2. Identify expected source files.
3. Register previously unseen files.
4. Compare file size and modification timestamps.
5. Detect new or modified files.
6. Mark eligible files as PENDING.
7. Select pending files by source category.
8. Process only the relevant source files.
9. Apply data quality transformations.
10. Merge records into Silver Delta tables.
11. Update the control table after successful processing.

### Change Detection

Implemented Delta Lake MERGE operations to identify new and modified files.

File changes are detected using:

- Source file path.
- File size.
- Last modified timestamp.

Modified files are returned to PENDING status for reprocessing.

### Delta MERGE Operations

Implemented MERGE operations using appropriate business keys:

| Source | MERGE Key |
|---|---|
| Rooms | HotelID + BusinessDate |
| F&B | HotelID + BusinessDate |
| Budget | HotelID + BusinessDate |
| Sales | HotelID + BusinessDate + Segment |
| Expenses | Full record-level deduplication followed by controlled date-range replacement |

Expenses were handled separately because the source data does not contain a unique transaction identifier. Multiple expense records within the same hotel, department and business date may be legitimate.

---

# 4. Gold Layer – Business Transformations

Created `LH_Hotel_Gold` to store business-ready datasets.

The Gold transformation layer enriches the cleansed Silver data and calculates operational and financial KPIs.

### Gold Tables

```text
gold_daily_rooms
gold_daily_fb
gold_daily_budget
gold_daily_sales
gold_daily_expenses
gold_dim_hotel
```

### Derived KPIs

**Room Performance**

- Occupancy Percentage
- Average Daily Rate (ADR)
- Revenue per Available Room (RevPAR)

**F&B Performance**

- F&B Profit
- F&B Profit Margin
- Average Spend per Cover

**Budget Performance**

- Total Budget
- Room Budget
- F&B Budget

**Sales Performance**

- Sales revenue by hotel.
- Sales revenue by business segment.

**Expense Performance**

- Operating expenditure by hotel.
- Department-level expenditure analysis.

Invalid records were not used indiscriminately in KPI calculations.

Sales revenue was kept separate from room and F&B revenue to avoid double-counting financial measures without an established business rule.

---

# 5. Fabric Warehouse – Dimensional Modelling

Created `WH_Hotel_Analytics` and implemented a dimensional model using a star-schema approach.

### Dimension Tables

| Dimension | Purpose |
|---|---|
| DimHotel | Hotel reference information |
| DimDate | Calendar and business date attributes |
| DimDepartment | Expense department reference |
| DimSegment | Sales segment reference |

### Fact Tables

| Fact Table | Purpose |
|---|---|
| FactRoomPerformance | Room revenue and occupancy |
| FactFBPerformance | F&B revenue, cost and profitability |
| FactBudget | Budget measures |
| FactSales | Sales revenue by segment |
| FactExpenses | Operating expenses |

### Modelling Approach

- Surrogate keys were implemented for dimensions.
- Fact tables were linked to dimensions using foreign keys.
- Date dimensions were created to support time-based analysis.
- Separate fact tables were used for different business processes and grains.
- Foreign key validation was performed to identify unmatched dimension records.

All five fact tables were validated against their corresponding dimensions, with zero unmatched foreign keys in the initial warehouse validation.

---

# 6. Pipeline Orchestration and Automation

Developed Microsoft Fabric Data Factory pipelines to orchestrate the data engineering workflow.

### Control and Incremental Pipeline

`PL_GlobalStay_Incremental`

Responsible for:

- Running the control notebook.
- Discovering new and modified files.
- Identifying pending source files.
- Conditionally executing source-specific incremental notebooks.
- Updating processing status.

### Control Notebook

`NB_GlobalStay_Control`

Responsible for:

- Source file discovery.
- File registration.
- Change detection.
- Pending file identification.
- Building an execution plan.
- Returning execution information to the pipeline.

### Master Pipeline

`PL_GlobalStay_Master`

Designed to coordinate the overall data processing workflow:

1. Incremental processing.
2. Silver transformations.
3. Gold transformations.
4. Warehouse loading.

Pipeline dependencies were configured to ensure downstream processing follows successful upstream execution.

### Scheduling

Configured a daily schedule for `PL_GlobalStay_Master` in Microsoft Fabric.

The objective is to automate daily data processing without manually starting individual notebooks.

**Operational status:** The schedule has been configured. Final successful end-to-end scheduled execution remains subject to validation.

---

# 7. Data Volume and Validation Results

The project processes 365 days of synthetic hotel operational data.

### Source Processing Results

| Source | Files Processed | Silver Records |
|---|---:|---:|
| Rooms | 365 | 1,825 |
| F&B | 365 | 1,825 |
| Budget | 365 | 1,825 |
| Sales | 365 | 5,475 |
| Expenses | 365 | 7,300 |
| **Total** | **1,825** | **18,250** |

### Silver Data Quality Results

| Source | Valid | Review Required |
|---|---:|---:|
| Rooms | 1,818 | 7 |
| F&B | 1,815 | 10 |
| Budget | 1,816 | 9 |
| Sales | 5,475 | 0 |
| Expenses | 7,300 | 0 |
| **Total** | **18,224** | **26** |

### Validation Checks

The following checks were completed:

- 365 source files per category successfully processed.
- No missing BusinessDate values in the verified Silver datasets.
- No duplicate hotel-date keys in Rooms, F&B or Budget.
- No duplicate hotel-date-segment keys in Sales.
- Exact duplicate expense records removed.
- 365 distinct business dates across each Silver source.
- All initial warehouse fact-to-dimension key validation checks passed.

---

# 8. Engineering Challenges and Solutions

The project involved solving several practical data engineering challenges.

### 1. Inconsistent Date Formats

Some Sales records contained dates in `dd/MM/yyyy` rather than `yyyy-MM-dd`.

**Solution:** Implemented date parsing using PySpark `coalesce()` and multiple date formats.

### 2. Duplicate Source Records

Some daily expense files contained exact duplicate records.

**Solution:** Used exact record-level deduplication without incorrectly assuming that hotel, department and date uniquely identify an expense transaction.

### 3. Missing Financial Values

Some records contained missing room, F&B or budget revenue values.

**Solution:** Preserved null financial values and classified affected records as REVIEW_REQUIRED rather than replacing missing values with zero.

### 4. Incremental File Tracking

Repeatedly processing all historical files would create unnecessary computation.

**Solution:** Implemented a Delta-based control table and file metadata comparison to identify new and modified source files.

### 5. Delta Lake Incremental Updates

Incoming records needed to update existing Silver records without creating duplicate business keys.

**Solution:** Implemented Delta MERGE operations using the appropriate business grain.

### 6. Fabric Spark Capacity Limitations

During pipeline execution, Fabric Trial capacity returned HTTP 430 errors:

`TooManyRequestsForCapacity`

**Solution and investigation:**

- Reviewed Spark job monitoring.
- Inspected active and queued jobs.
- Reviewed workspace Spark configuration.
- Enabled high-concurrency settings.
- Reviewed notebook execution dependencies and pipeline sequencing.

Capacity reliability remains an area for further validation and optimisation.

---

# 9. Repository Structure

Suggested GitHub repository structure:

```text
GlobalStay-Hotel-Analytics/
│
├── README.md
│
├── architecture/
│   ├── architecture-diagram.png
│   └── data-flow-diagram.png
│
├── data/
│   ├── sample/
│   └── data_dictionary/
│
├── notebooks/
│   ├── NB_GlobalStay_Control.ipynb
│   ├── NB_Incremental_Rooms.ipynb
│   ├── NB_Incremental_FB.ipynb
│   ├── NB_Incremental_Budget.ipynb
│   ├── NB_Incremental_Sales.ipynb
│   ├── NB_Incremental_Expenses.ipynb
│   ├── NB_Hotel_Rooms_Silver_Cleansing.ipynb
│   ├── NB_Hotel_FB_Silver_Cleansing.ipynb
│   ├── NB_Hotel_Budget_Silver_Cleansing.ipynb
│   ├── NB_Hotel_Sales_Silver_Cleansing.ipynb
│   ├── NB_Hotel_Expenses_Silver_Cleansing.ipynb
│   └── NB_GlobalStay_Gold_Transformation.ipynb
│
├── warehouse/
│   ├── dimensions/
│   ├── facts/
│   └── validation/
│
├── pipelines/
│   ├── PL_GlobalStay_Master
│   └── PL_GlobalStay_Incremental
│
├── powerbi/
│   └── reports/
│
└── screenshots/
    ├── bronze-lakehouse.png
    ├── silver-lakehouse.png
    ├── gold-lakehouse.png
    ├── incremental-control-table.png
    ├── warehouse-star-schema.png
    └── pipeline-orchestration.png
```

The repository structure is a proposed organisation for exporting and documenting the Fabric artefacts. Fabric workspace objects should not be represented as ordinary files unless exported into supported formats.

---

# 10. Skills Demonstrated

This project demonstrates practical experience in:

- Microsoft Fabric architecture.
- Lakehouse and Medallion Architecture.
- PySpark data engineering.
- Python data processing.
- Delta Lake and MERGE operations.
- Incremental ETL development.
- Data quality engineering.
- File-level change detection.
- Pipeline orchestration.
- Conditional execution.
- Data warehousing.
- Star-schema dimensional modelling.
- SQL development.
- Spark capacity monitoring.
- Data engineering troubleshooting.

---

# 11. Future Improvements

Potential enhancements include:

1. Implement automated failure recovery and retry mechanisms.
2. Add more robust file content checksums for change detection.
3. Implement late-arriving data correction and historical reprocessing.
4. Add pipeline failure notifications and operational monitoring.
5. Complete and validate the scheduled end-to-end workflow.
6. Add automated Warehouse loading and reconciliation checks.
7. Connect Power BI semantic models and commercial performance dashboards.
8. Explore an external Azure Data Lake Storage Gen2 landing zone.
9. Implement automated deployment and version control for Fabric artefacts.

---

# 12. Project Status

| Component | Status |
|---|---|
| Bronze Lakehouse | Completed |
| Silver Lakehouse | Completed |
| Gold Lakehouse | Created; full incremental validation outstanding |
| Daily source ingestion | Completed |
| Data quality transformations | Completed |
| Incremental processing | Implemented and verified |
| Delta Lake MERGE | Implemented |
| Warehouse star schema | Created and initially validated |
| Pipeline orchestration | Configured |
| Daily schedule | Configured |
| End-to-end scheduled validation | Pending |
| Spark capacity reliability | Further investigation required |
| Power BI reporting | Further integration and validation |

## Conclusion

GlobalStay Hotel Analytics demonstrates the design and implementation of a multi-layer data engineering platform using Microsoft Fabric.

The project covers the complete data engineering lifecycle, from raw file ingestion and incremental processing to data quality validation, business transformations and dimensional data modelling.

It provides a practical demonstration of how modern cloud data platforms can support scalable, controlled and analytics-ready data processing for a multi-hotel organisation.

**Project Type:** Personal Data Engineering Portfolio Project  
**Platform:** Microsoft Fabric  
**Architecture:** Medallion Architecture  
**Processing:** PySpark and Delta Lake  
**Warehouse:** Microsoft Fabric Warehouse  
**Data:** Synthetic hotel operational and financial datasets
