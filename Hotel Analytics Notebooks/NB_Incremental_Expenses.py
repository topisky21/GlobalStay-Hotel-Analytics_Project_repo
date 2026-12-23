#!/usr/bin/env python
# coding: utf-8

# ## NB_Incremental_Expenses
# 
# New notebook

# In[1]:


# Discover Pending files

from notebookutils import mssparkutils
from datetime import datetime

root_path = "Files/incoming/daily"

date_folders = mssparkutils.fs.ls(root_path)

expenses_files = []

for folder in date_folders:
    if not folder.isDir:
        continue

    folder_name = folder.name.rstrip("/")

    try:
        business_date = datetime.strptime(
            folder_name, "%Y-%m-%d"
        ).date()
    except ValueError:
        continue

    for file in mssparkutils.fs.ls(folder.path):
        if file.name == "daily_expenses.csv":
            expenses_files.append({
                "SourceFilePath": file.path,
                "BusinessDate": business_date,
                "SourceType": "EXPENSES",
                "FileSizeBytes": int(file.size),
                "LastModified": datetime.fromtimestamp(
                    file.modifyTime / 1000
                )
            })

print("Expenses files discovered:", len(expenses_files))


# In[3]:


# Register Pending files

from pyspark.sql import functions as F
expenses_new_df = spark.createDataFrame(expenses_files)

expenses_new_df = (
    expenses_new_df
    .withColumn("ProcessingStatus", F.lit("PENDING"))
    .withColumn("ProcessedAt", F.lit(None).cast("timestamp"))
    .withColumn("ErrorMessage", F.lit(None).cast("string"))
)

control_df = spark.table("control_file_processing")

unregistered_expenses_df = (
    expenses_new_df.alias("new")
    .join(
        control_df.select("SourceFilePath").alias("existing"),
        on="SourceFilePath",
        how="left_anti"
    )
)

(
    unregistered_expenses_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("control_file_processing")
)

print(
    "New Expenses files registered:",
    unregistered_expenses_df.count()
)
(
    spark.table("control_file_processing") 
    .filter(F.col("SourceType") == "EXPENSES") 
    .groupBy("ProcessingStatus") 
    .count() 
    .show()
)


# In[4]:


# Read pending files

expenses_pending_df = (
    spark.table("control_file_processing")
    .filter(
        (F.col("SourceType") == "EXPENSES") &
        (F.col("ProcessingStatus") == "PENDING")
    )
    .select(
        "SourceFilePath",
        "BusinessDate",
        "FileSizeBytes",
        "LastModified"
    )
)

expenses_pending_paths = [
    row["SourceFilePath"]
    for row in expenses_pending_df.collect()
]

expenses_incremental_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(expenses_pending_paths)
    .withColumn("SourceFilePath", F.input_file_name())
)

print("Pending Expenses files:", expenses_pending_df.count())

print(
    "Total incoming Expenses records:",
    expenses_incremental_df.count()
)

expenses_incremental_df.printSchema()

display(expenses_incremental_df.limit(10))


# In[6]:


# Investidage expenses data quality

# 1. Exact duplicate records
print("Total records:", expenses_incremental_df.count())

print(
    "Exact duplicate records:",
    expenses_incremental_df.count()
    - expenses_incremental_df.dropDuplicates().count()
)

# 2. Missing critical fields
expenses_incremental_df.select(
    F.count(F.when(F.col("HotelID").isNull(), 1)).alias("Missing_HotelID"),
    F.count(F.when(F.col("BusinessDate").isNull(), 1)).alias("Missing_BusinessDate"),
    F.count(F.when(F.col("Department").isNull(), 1)).alias("Missing_Department"),
    F.count(F.when(F.col("ActualCost").isNull(), 1)).alias("Missing_ActualCost")
).show()

# 3. Negative expense values
print(
    "Negative ActualCost records:",
    expenses_incremental_df.filter(
        F.col("ActualCost") < 0
    ).count()
)

# 4. Inspect existing Silver schema
spark.table("LH_Hotel_Silver.dbo.silver_daily_expenses").printSchema()

# 5. Inspect possible repeated hotel-date-department combinations
expenses_incremental_df.groupBy(
    "HotelID",
    "BusinessDate",
    "Department"
).count().filter(
    F.col("count") > 1
).show(20, False)


# In[8]:


# Compare BusinessDate with SourceFileDate
print(
    "BusinessDate / SourceFileDate mismatches:",
    expenses_incremental_df.filter(
        F.col("BusinessDate") != F.col("SourceFileDate")
    ).count()
)

# Check records per business date
expenses_incremental_df.groupBy(
    "BusinessDate"
).count().orderBy(
    "BusinessDate"
).show(15, False)

# Inspect exact duplicate rows
duplicate_expenses_df = (
    expenses_incremental_df
    .groupBy(
        "BusinessDate",
        "HotelID",
        "Department",
        "ActualCost",
        "IngestionDate",
        "SourceFileDate",
        "SourceFilePath"
    )
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_expenses_df)

# Check existing Silver record count
print(
    "Existing Silver Expenses records:",
    spark.table("LH_Hotel_Silver.dbo.silver_daily_expenses").count()
)


# In[9]:


from pyspark.sql import functions as F

# Identify the fields that define an exact duplicate.
expense_business_columns = [
    "BusinessDate",
    "HotelID",
    "Department",
    "ActualCost",
    "IngestionDate",
    "SourceFileDate"
]

# Keep one copy of each exact duplicate.
expenses_dedup_df = (
    expenses_incremental_df
    .dropDuplicates(expense_business_columns)
)

# Build a separate audit of duplicate rows.
expense_duplicate_audit_df = (
    expenses_incremental_df
    .groupBy(*expense_business_columns)
    .count()
    .filter(F.col("count") > 1)
    .withColumn(
        "DuplicateCopiesRemoved",
        F.col("count") - 1
    )
)

print("Incoming records:", expenses_incremental_df.count())
print("Records after exact deduplication:", expenses_dedup_df.count())
print(
    "Duplicate copies identified:",
    expense_duplicate_audit_df
    .agg(F.sum("DuplicateCopiesRemoved"))
    .first()[0]
)

print(
    "Distinct business dates:",
    expenses_dedup_df.select("BusinessDate").distinct().count()
)

# Check records per date after deduplication.
expenses_dedup_df.groupBy(
    "BusinessDate"
).count().orderBy(
    "BusinessDate"
).show(15, False)


# In[13]:


from pyspark.sql import functions as F

# ============================================================
# 1. REMOVE EXACT DUPLICATE SOURCE ROWS
# ============================================================

expenses_dedup_df = expenses_incremental_df.dropDuplicates()

print("Incoming Expenses records:", expenses_incremental_df.count())
print("Records after exact deduplication:", expenses_dedup_df.count())


# ============================================================
# 2. APPLY DATA QUALITY RULES
# ============================================================

expenses_ready_df = (
    expenses_dedup_df
    .withColumn(
        "ActualCost",
        F.col("ActualCost").cast("decimal(18,2)")
    )
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("HotelID").isNull() |
            F.col("BusinessDate").isNull() |
            F.col("Department").isNull() |
            F.col("ActualCost").isNull() |
            (F.col("ActualCost") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
    .select(
        "BusinessDate",
        "HotelID",
        "Department",
        "ActualCost",
        "IngestionDate",
        "SourceFileDate",
        "DataQualityStatus"
    )
)


# ============================================================
# 3. VALIDATE THE PREPARED DATA
# ============================================================

prepared_count = expenses_ready_df.count()

print("Prepared Expenses records:", prepared_count)

expenses_ready_df.groupBy(
    "DataQualityStatus"
).count().show()

print(
    "Missing BusinessDate:",
    expenses_ready_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

print(
    "Duplicate exact records remaining:",
    prepared_count - expenses_ready_df.dropDuplicates().count()
)

print(
    "Distinct business dates:",
    expenses_ready_df.select("BusinessDate").distinct().count()
)

expenses_ready_df.groupBy(
    "BusinessDate"
).count().orderBy(
    "BusinessDate"
).show(15, False)


# ============================================================
# 4. DERIVE DYNAMIC REPLACEMENT DATE BOUNDARIES
# ============================================================

date_range = expenses_ready_df.agg(
    F.min("BusinessDate").alias("MinDate"),
    F.max("BusinessDate").alias("MaxDate")
).first()

min_date = date_range["MinDate"]
max_date = date_range["MaxDate"]

if min_date is None or max_date is None:
    raise ValueError("No valid BusinessDate values found.")

print("Dynamic replacement start date:", min_date)
print("Dynamic replacement end date:", max_date)


# ============================================================
# 5. CHECK THE EXISTING SILVER TABLE SCHEMA
# ============================================================

target_table = "LH_Hotel_Silver.dbo.silver_daily_expenses"

print("New Schema:")
expenses_ready_df.printSchema()

print("Existing Schema:")
spark.table(target_table).printSchema()


# ============================================================
# 6. REPLACE THE DYNAMIC BUSINESS DATE RANGE
# ============================================================

replace_condition = (
    f"BusinessDate >= '{min_date}' "
    f"AND BusinessDate <= '{max_date}'"
)

print("Delta replacement condition:", replace_condition)

(
    expenses_ready_df.write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", replace_condition)
    .saveAsTable(target_table)
)

print("Expenses Silver snapshot replacement completed.")


# ============================================================
# 7. VERIFY THE SILVER TABLE
# ============================================================

silver_expenses_df = spark.table(target_table)

print("Total Silver Expenses records:", silver_expenses_df.count())

silver_expenses_df.groupBy(
    "DataQualityStatus"
).count().show()

silver_expenses_df.agg(
    F.min("BusinessDate").alias("MinimumBusinessDate"),
    F.max("BusinessDate").alias("MaximumBusinessDate"),
    F.countDistinct("BusinessDate").alias("DistinctBusinessDates")
).show()


# In[14]:


from delta.tables import DeltaTable
from pyspark.sql import functions as F

# Retrieve pending Expenses files
pending_expenses_control_df = (
    spark.table("control_file_processing")
    .filter(
        (F.col("SourceType") == "EXPENSES") &
        (F.col("ProcessingStatus") == "PENDING")
    )
    .select("SourceFilePath")
)

print(
    "Pending Expenses files:",
    pending_expenses_control_df.count()
)

# Update the control table
control_delta = DeltaTable.forName(
    spark,
    "control_file_processing"
)

(
    control_delta.alias("target")
    .merge(
        pending_expenses_control_df.alias("source"),
        """
        target.SourceFilePath = source.SourceFilePath
        AND target.SourceType = 'EXPENSES'
        AND target.ProcessingStatus = 'PENDING'
        """
    )
    .whenMatchedUpdate(set={
        "ProcessingStatus": "'SUCCESS'",
        "ProcessedAt": "current_timestamp()",
        "ErrorMessage": "CAST(NULL AS STRING)"
    })
    .execute()
)

print("Expenses control table updated.")


# In[15]:


spark.table("control_file_processing") \
    .filter(F.col("SourceType") == "EXPENSES") \
    .groupBy("ProcessingStatus") \
    .count() \
    .show()


# In[ ]:


notebookutils.session.stop()

