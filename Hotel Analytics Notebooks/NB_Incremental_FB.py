#!/usr/bin/env python
# coding: utf-8

# ## NB_Incremental_FB
# 
# New notebook

# In[ ]:


from pyspark.sql import functions as F

control_df = spark.read.table("control_file_processing")

pending_fb_df = (
    control_df
    .filter(
        (F.col("SourceType") == "FB") &
        (F.col("ProcessingStatus") == "PENDING")
    )
    .select(
        "SourceFilePath",
        "BusinessDate",
        "FileSizeBytes",
        "LastModified"
    )
)

print("Pending F&B files:", pending_fb_df.count())

display(pending_fb_df.limit(10))


# In[ ]:


pending_fb_paths = [
    row["SourceFilePath"]
    for row in pending_fb_df.collect()
]

fb_incremental_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(pending_fb_paths)
    .withColumn("SourceFilePath", F.input_file_name())
)

print("Total incoming F&B records:", fb_incremental_df.count())

fb_incremental_df.printSchema()

display(fb_incremental_df.limit(10))


# In[ ]:


# Check exact duplicates
fb_deduplicated_df = fb_incremental_df.dropDuplicates()

print("Records before deduplication:", fb_incremental_df.count())
print("Records after deduplication:", fb_deduplicated_df.count())
print(
    "Exact duplicates removed:",
    fb_incremental_df.count() - fb_deduplicated_df.count()
)

# Check duplicate business keys
duplicate_fb_keys = (
    fb_deduplicated_df
    .groupBy("HotelID", "BusinessDate")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate hotel-date keys:", duplicate_fb_keys.count())

display(duplicate_fb_keys)


# In[ ]:


fb_quality_checks = {
    "Missing HotelID": F.col("HotelID").isNull(),
    "Missing BusinessDate": F.col("BusinessDate").isNull(),
    "Missing FBRevenue": F.col("FBRevenue").isNull(),
    "Missing FBCost": F.col("FBCost").isNull(),
    "Missing Covers": F.col("Covers").isNull(),
    "Negative FBRevenue": F.col("FBRevenue") < 0,
    "Negative FBCost": F.col("FBCost") < 0,
    "Negative Covers": F.col("Covers") < 0
}

for issue, condition in fb_quality_checks.items():
    count = fb_deduplicated_df.filter(condition).count()
    print(f"{issue}: {count}")


# In[ ]:


fb_ready_df = (
    fb_deduplicated_df
    .withColumn(
        "FBRevenue",
        F.col("FBRevenue").cast("double")
    )
    .withColumn(
        "FBCost",
        F.col("FBCost").cast("double")
    )
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("HotelID").isNull() |
            F.col("BusinessDate").isNull() |
            F.col("FBRevenue").isNull() |
            F.col("FBCost").isNull() |
            F.col("Covers").isNull() |
            (F.col("FBRevenue") < 0) |
            (F.col("FBCost") < 0) |
            (F.col("Covers") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
    .select(
        "BusinessDate",
        "HotelID",
        "FBRevenue",
        "FBCost",
        "Covers",
        "IngestionDate",
        "SourceFileDate",
        "DataQualityStatus"
    )
)

print("Total records:", fb_ready_df.count())

print(
    "Missing BusinessDate:",
    fb_ready_df.filter(F.col("BusinessDate").isNull()).count()
)

print(
    "Duplicate hotel-date keys:",
    fb_ready_df
    .groupBy("HotelID", "BusinessDate")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

fb_ready_df.groupBy("DataQualityStatus").count().show()
silver_fb_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_fb"
)

print("EXISTING SILVER F&B SCHEMA")
silver_fb_df.printSchema()

print("READY F&B SCHEMA")
fb_ready_df.printSchema()


# In[ ]:


from delta.tables import DeltaTable

target = DeltaTable.forName(
    spark,
    "LH_Hotel_Silver.dbo.silver_daily_fb"
)

(
    target.alias("t")
    .merge(
        fb_ready_df.alias("s"),
        """
        t.HotelID = s.HotelID
        AND t.BusinessDate = s.BusinessDate
        """
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("F&B Silver MERGE completed.")


# In[ ]:


from pyspark.sql import functions as F

silver_fb_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_fb"
)

print("Total Silver records:", silver_fb_df.count())

print(
    "Missing BusinessDate:",
    silver_fb_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

print(
    "Duplicate hotel-date keys:",
    silver_fb_df
    .groupBy("HotelID", "BusinessDate")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

silver_fb_df.groupBy("DataQualityStatus").count().show()

display(
    silver_fb_df
    .orderBy("BusinessDate", "HotelID")
    .limit(10)
)


# In[ ]:


print("Pending F&B files:", pending_fb_df.count())

print(
    "Distinct F&B source files loaded:",
    fb_incremental_df.select("SourceFilePath").distinct().count()
)

print(
    "Distinct business dates loaded:",
    fb_ready_df.select("BusinessDate").distinct().count()
)


# In[ ]:


from delta.tables import DeltaTable
from pyspark.sql import functions as F

control_target = DeltaTable.forName(
    spark,
    "control_file_processing"
)

processed_fb_files = (
    pending_fb_df
    .select("SourceFilePath")
    .distinct()
)

(
    control_target.alias("t")
    .merge(
        processed_fb_files.alias("s"),
        """
        t.SourceFilePath = s.SourceFilePath
        AND t.SourceType = 'FB'
        AND t.ProcessingStatus = 'PENDING'
        """
    )
    .whenMatchedUpdate(
        set={
            "ProcessingStatus": F.lit("SUCCESS"),
            "ProcessedAt": F.current_timestamp(),
            "ErrorMessage": F.lit(None).cast("string")
        }
    )
    .execute()
)

print("F&B control-table update completed.")

control_df.filter(
    F.col("SourceType") == "FB"
).groupBy("ProcessingStatus").count().show()


# In[ ]:


notebookutils.session.stop()

