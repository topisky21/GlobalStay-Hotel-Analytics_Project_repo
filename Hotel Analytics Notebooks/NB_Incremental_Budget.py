#!/usr/bin/env python
# coding: utf-8

# ## NB_Incremental_Budget
# 
# New notebook

# In[4]:


from notebookutils import mssparkutils

root_path = "Files/incoming/daily"

date_folders = mssparkutils.fs.ls(root_path)

budget_files = []

for folder in date_folders:
    if not folder.isDir:
        continue

    folder_name = folder.name.rstrip("/")

    if len(folder_name) != 10:
        continue

    files_in_folder = mssparkutils.fs.ls(folder.path)

    for file in files_in_folder:
        if file.name == "budget.csv":
            budget_files.append({
                "SourceFilePath": file.path,
                "BusinessDate": folder_name,
                "SourceType": "BUDGET",
                "FileSizeBytes": int(file.size),
                "LastModified": datetime.fromtimestamp(
                    file.modifyTime / 1000
                )
            })

print("Budget files discovered:", len(budget_files))


# In[3]:


from pyspark.sql import functions as F

new_budget_df = spark.createDataFrame(budget_files)

new_budget_df = (
    new_budget_df
    .withColumn("ProcessingStatus", F.lit("PENDING"))
    .withColumn("ProcessedAt", F.lit(None).cast("timestamp"))
    .withColumn("ErrorMessage", F.lit(None).cast("string"))
)

control_df = spark.table("control_file_processing")

unregistered_budget_df = (
    new_budget_df.alias("new")
    .join(
        control_df.select("SourceFilePath").alias("existing"),
        on="SourceFilePath",
        how="left_anti"
    )
)

(
    unregistered_budget_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("control_file_processing")
)

print(
    "New Budget files registered:",
    unregistered_budget_df.count()
)

control_df = spark.table("control_file_processing")



# In[3]:


from pyspark.sql import functions as F

control_df = spark.read.table("control_file_processing")

pending_budget_df = (
    control_df
    .filter(
        (F.col("ProcessingStatus") == "PENDING") &
        (F.col("SourceType")== "BUDGET")
    )
    .select(
    "SourceFilePath",
    "BusinessDate",
    "SourceType",
    "LastModified"
    )
)

print("pending budget files:", pending_budget_df.count())




# In[4]:


pending_budget_paths = [
    row["SourceFilePath"]
    for row in pending_budget_df.collect()
]

budget_incremental_df= (
    spark.read
    .option("header", "true")
    .option("inferschema", "true")
    .csv(pending_budget_paths)
    .withColumn("SourceFilePath", F.input_file_name())
)

print("Total incoming Budget records:", budget_incremental_df.count())

budget_incremental_df.printSchema()

display(budget_incremental_df.limit(10))


# In[5]:


from pyspark.sql import functions as F

# 1. Check exact duplicate records
print("Total records:", budget_incremental_df.count())
print(
    "Exact duplicate records:",
    budget_incremental_df.count()
    - budget_incremental_df.dropDuplicates().count()
)

# 2. Check duplicate hotel-date business keys
budget_incremental_df.groupBy(
    "HotelID", "BusinessDate"
).count().filter(
    F.col("count") > 1
).show(20, False)

# 3. Check missing critical fields
budget_incremental_df.select(
    F.count(F.when(F.col("HotelID").isNull(), 1)).alias("Missing_HotelID"),
    F.count(F.when(F.col("BusinessDate").isNull(), 1)).alias("Missing_BusinessDate"),
    F.count(F.when(F.col("RoomBudget").isNull(), 1)).alias("Missing_RoomBudget"),
    F.count(F.when(F.col("FBBudget").isNull(), 1)).alias("Missing_FBBudget")
).show()

# 4. Check negative budget values
budget_incremental_df.select(
    F.count(F.when(F.col("RoomBudget") < 0, 1)).alias("Negative_RoomBudget"),
    F.count(F.when(F.col("FBBudget") < 0, 1)).alias("Negative_FBBudget")
).show()

# 5. Inspect the existing Silver target schema
spark.table("LH_Hotel_Silver.dbo.silver_daily_budget").printSchema()


# In[6]:


budget_ready_df = (
    budget_incremental_df
    .dropDuplicates()
    .select(
        F.col("BusinessDate").cast("date"),
        F.col("HotelID").cast("string"),
        F.col("RoomBudget").cast("double"),
        F.col("FBBudget").cast("double"),
        F.col("IngestionDate").cast("date"),
        F.col("SourceFileDate").cast("date"),
    )
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("BusinessDate").isNull()|
            F.col("HotelID").isNull()|
            F.col("RoomBudget").isNull()|
            F.col("FBBudget").isNull()|
            (F.col("RoomBudget")<0)|
            (F.col("FBBudget")<0),
            "REVIEW_REQUIRED"
        )
        .otherwise("VALID")
    )
)

print("Total Records:", budget_ready_df.count())
budget_ready_df.groupBy("DataQualityStatus").count().show()
budget_ready_df.printSchema()


# In[8]:


from delta.tables import DeltaTable

silver_budget_table = DeltaTable.forName(
    spark,
    "LH_Hotel_Silver.dbo.silver_daily_budget"
)

(
  silver_budget_table.alias("t")
  .merge(
    budget_ready_df.alias("s"),
    """
    t.HotelID=s.HotelID
    AND t.BusinessDate = s.BusinessDate
    """
  )
  .whenMatchedUpdateAll()  
  .whenNotMatchedInsertAll()
  .execute()
)

print("Budget Silver MERGE completed.")


# In[10]:


budget_silver_df = spark.table("LH_Hotel_Silver.dbo.silver_daily_budget")

print("Total Silver records:", budget_silver_df.count())

print(
    "Missing BusinessDate:",
    budget_silver_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

print(
    "Duplicate hotel-date keys:",
    budget_silver_df.groupBy(
        "HotelID", "BusinessDate"
    ).count().filter(
        F.col("count") > 1
    ).count()
)

budget_silver_df.groupBy(
    "DataQualityStatus"
).count().show()

# Verify source-file coverage
print(
    "Distinct source files loaded:",
    budget_incremental_df.select(
        "SourceFilePath"
    ).distinct().count()
)

print(
    "Distinct business dates:",
    budget_silver_df.select(
        "BusinessDate"
    ).distinct().count()
)


# In[12]:


from delta.tables import DeltaTable
from pyspark.sql import functions as F

control_table = DeltaTable.forName(
    spark,
    "control_file_processing"
)

(
    control_table.alias("t")
    .merge(
        pending_budget_df.alias("s"),
        """
        t.SourceFilePath = s.SourceFilePath
        AND t.SourceType = 'BUDGET'
        AND t.ProcessingStatus = 'PENDING'
        """
    )
    .whenMatchedUpdate(set={
        "ProcessingStatus": F.lit("SUCCESS"),
        "ProcessedAt": F.current_timestamp(),
        "ErrorMessage": F.lit(None).cast("string")
    })
    .execute()
)

spark.table("control_file_processing") \
    .filter(F.col("SourceType") == "BUDGET") \
    .groupBy("ProcessingStatus") \
    .count() \
    .show()

notebookutils.session.stop()

