#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Control
# 
# null

# In[3]:


from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    TimestampType,
    LongType
)

control_schema = StructType([
    StructField("SourceFilePath", StringType(), False),
    StructField("BusinessDate", DateType(), True),
    StructField("SourceType", StringType(), False),
    StructField("FileSizeBytes", LongType(), True),
    StructField("LastModified", TimestampType(), True),
    StructField("ProcessingStatus", StringType(), False),
    StructField("ProcessedAt", TimestampType(), True),
    StructField("ErrorMessage", StringType(), True)
])

empty_control_df = spark.createDataFrame([], control_schema)

empty_control_df.write \
    .format("delta") \
    .mode("ignore") \
    .saveAsTable("control_file_processing")

print("Control table created or already exists.")


# In[1]:


from notebookutils import mssparkutils
from datetime import datetime

# Root folder containing the date folders
root_path = "Files/incoming/daily"

# Expected source files and their source types
expected_files = {
    "daily_rooms.csv": "ROOMS",
    "daily_fb.csv": "FB",
    "daily_budget.csv": "BUDGET",
    "daily_sales.csv": "SALES",
    "daily_expenses.csv": "EXPENSES"
}

# Discover existing date folders
date_folders = mssparkutils.fs.ls(root_path)

discovered_files = []

for folder in date_folders:

    if not folder.isDir:
        continue

    folder_name = folder.name.rstrip("/")

    # Validate folder name as YYYY-MM-DD
    try:
        business_date = datetime.strptime(
            folder_name, "%Y-%m-%d"
        ).date()
    except ValueError:
        print(f"Skipping folder with invalid date: {folder_name}")
        continue

    # Inspect files inside the date folder
    files_in_folder = mssparkutils.fs.ls(folder.path)

    for file in files_in_folder:

        if file.isDir:
            continue

        if file.name in expected_files:

            discovered_files.append({
                "SourceFilePath": file.path,
                "BusinessDate": business_date,
                "SourceType": expected_files[file.name],
                "FileSizeBytes": int(file.size),
                "LastModified": datetime.fromtimestamp(
                    file.modifyTime / 1000
                )
            })

print("Discovered source files:", len(discovered_files))

for source_type in sorted(expected_files.values()):
    count = sum(
        1 for item in discovered_files
        if item["SourceType"] == source_type
    )
    print(f"{source_type}: {count} files")


# In[6]:


from pyspark.sql import functions as F
from delta.tables import DeltaTable

# 1. Convert discovered files into a Spark DataFrame
discovered_df = spark.createDataFrame(discovered_files)

# 2. Add processing-control columns
discovered_df = (
    discovered_df
    .withColumn("ProcessingStatus", F.lit("PENDING"))
    .withColumn("ProcessedAt", F.lit(None).cast("timestamp"))
    .withColumn("ErrorMessage", F.lit(None).cast("string"))
)

# 3. Access the existing Delta control table
control_delta = DeltaTable.forName(
    spark,
    "control_file_processing"
)

# 4. Register new files and detect modified files
(
    control_delta.alias("target")
    .merge(
        discovered_df.alias("source"),
        "target.SourceFilePath = source.SourceFilePath"
    )

    # If the file size or modification timestamp changes,
    # reset its processing status to PENDING.
    .whenMatchedUpdate(
        condition="""
            NOT (target.FileSizeBytes <=> source.FileSizeBytes)
            OR
            NOT (target.LastModified <=> source.LastModified)
        """,
        set={
            "BusinessDate": "source.BusinessDate",
            "SourceType": "source.SourceType",
            "FileSizeBytes": "source.FileSizeBytes",
            "LastModified": "source.LastModified",
            "ProcessingStatus": "'PENDING'",
            "ProcessedAt": "CAST(NULL AS TIMESTAMP)",
            "ErrorMessage": "CAST(NULL AS STRING)"
        }
    )

    # Insert files that have never been registered.
    .whenNotMatchedInsert(
        values={
            "SourceFilePath": "source.SourceFilePath",
            "BusinessDate": "source.BusinessDate",
            "SourceType": "source.SourceType",
            "FileSizeBytes": "source.FileSizeBytes",
            "LastModified": "source.LastModified",
            "ProcessingStatus": "'PENDING'",
            "ProcessedAt": "CAST(NULL AS TIMESTAMP)",
            "ErrorMessage": "CAST(NULL AS STRING)"
        }
    )
    .execute()
)

print("File registration and change detection completed.")
print(
    "Total Number of Pending files;", 
    control_delta.toDF()
    .filter(
        F.col("ProcessingStatus")=="PENDING")
        .count()
    )


# In[7]:


spark.sql("""
    SELECT
        SourceType,
        ProcessingStatus,
        COUNT(*) AS FileCount
    FROM control_file_processing
    GROUP BY SourceType, ProcessingStatus
    ORDER BY SourceType, ProcessingStatus
""").show()


# In[8]:


from pyspark.sql import functions as F

# Read the control table
control_df = spark.table("control_file_processing")

# Identify pending files by source
pending_files_df = (
    control_df
    .filter(F.col("ProcessingStatus") == "PENDING")
)

# Count pending files for each source
pending_summary_df = (
    pending_files_df
    .groupBy("SourceType")
    .agg(
        F.count("*").alias("PendingFileCount"),
        F.min("BusinessDate").alias("EarliestBusinessDate"),
        F.max("BusinessDate").alias("LatestBusinessDate")
    )
)

pending_summary_df.show(50, False)

# Create source-level processing flags
source_types = ["ROOMS", "FB", "BUDGET", "SALES", "EXPENSES"]

for source_type in source_types:

    count = (
        pending_files_df
        .filter(F.col("SourceType") == source_type)
        .count()
    )

    print(f"{source_type}: {count} pending files")


# In[9]:


from pyspark.sql import functions as F

# Define the supported source types and their notebook names
source_notebooks = {
    "ROOMS": "NB_Incremental_Rooms",
    "FB": "NB_Incremental_FB",
    "BUDGET": "NB_Incremental_Budget",
    "SALES": "NB_Incremental_Sales",
    "EXPENSES": "NB_Incremental_Expenses"
}

# Identify sources with pending files
pending_sources_df = (
    spark.table("control_file_processing")
    .filter(F.col("ProcessingStatus") == "PENDING")
    .groupBy("SourceType")
    .count()
)

pending_sources = {
    row["SourceType"]: row["count"]
    for row in pending_sources_df.collect()
}

# Prepare the execution plan
execution_plan = []

for source_type, notebook_name in source_notebooks.items():

    pending_count = pending_sources.get(source_type, 0)

    execution_plan.append({
        "SourceType": source_type,
        "NotebookName": notebook_name,
        "PendingFileCount": pending_count,
        "ShouldExecute": pending_count > 0
    })

# Display execution plan
for item in execution_plan:
    print(item)


# In[10]:


import json

# Convert execution plan into JSON
execution_result = {
    "TotalPendingFiles": sum(
        item["PendingFileCount"] for item in execution_plan
    ),
    "Sources": execution_plan
}

execution_result_json = json.dumps(execution_result)

print(execution_result_json)

# Return the result to the Fabric pipeline
notebookutils.notebook.exit(execution_result_json)

