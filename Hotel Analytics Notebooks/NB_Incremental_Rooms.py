#!/usr/bin/env python
# coding: utf-8

# ## NB_Incremental_Rooms
# 
# New notebook

# In[7]:


from pyspark.sql import functions as F

# Read the control table
control_df = spark.table("control_file_processing")

# Get only pending Rooms files
pending_rooms_df = (
    control_df
    .filter(
        (F.col("SourceType") == "ROOMS") &
        (F.col("ProcessingStatus") == "PENDING")
    )
    .select(
        "SourceFilePath",
        "BusinessDate",
        "FileSizeBytes",
        "LastModified"
    )
)

print("Pending Rooms files:", pending_rooms_df.count())

display(pending_rooms_df)


# In[8]:


from pyspark.sql import functions as F

# Collect pending file paths
pending_rooms_paths = [
    row["SourceFilePath"]
    for row in pending_rooms_df.collect()
]

if pending_rooms_paths:

    # Read all pending Rooms files
    rooms_incremental_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(pending_rooms_paths)
        .withColumn(
            "SourceFilePath",
            F.input_file_name()
        )
    )

    # Extract the business date from the folder path
    rooms_incremental_df = rooms_incremental_df.withColumn(
        "FolderBusinessDate",
        F.to_date(
            F.regexp_extract(
                F.col("SourceFilePath"),
                r"/(\d{4}-\d{2}-\d{2})/daily_rooms\.csv$",
                1
            ),
            "yyyy-MM-dd"
        )
    )

    print("Files selected:", len(pending_rooms_paths))
    print("Records loaded:", rooms_incremental_df.count())

    display(rooms_incremental_df)

else:
    print("No pending Rooms files found.")


# In[9]:


rooms_incremental_df.groupBy(
    "FolderBusinessDate"
).count().orderBy(
    "FolderBusinessDate"
).show(20, False)


# In[10]:


# Inspect incoming incremental data
print("INCOMING ROOMS DATA")
rooms_incremental_df.printSchema()

# Inspect existing Silver table
print("EXISTING SILVER ROOMS TABLE")
silver_rooms_df = spark.table("LH_Hotel_Silver.dbo.silver_daily_rooms")
silver_rooms_df.printSchema()

# Preview incoming records
display(rooms_incremental_df.limit(5))

# Preview existing Silver records
display(silver_rooms_df.limit(5))


# In[11]:


duplicate_rooms_keys = (
    rooms_incremental_df
    .groupBy("HotelID", "FolderBusinessDate")
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Duplicate hotel-date keys:",
    duplicate_rooms_keys.count()
)

display(duplicate_rooms_keys)


# In[12]:


duplicate_keys = (
    rooms_incremental_df
    .groupBy("HotelID", "FolderBusinessDate")
    .count()
    .filter(F.col("count") > 1)
    .select("HotelID", "FolderBusinessDate")
)

duplicate_records_df = (
    rooms_incremental_df
    .join(
        duplicate_keys,
        on=["HotelID", "FolderBusinessDate"],
        how="inner"
    )
    .orderBy("FolderBusinessDate", "HotelID")
)

display(duplicate_records_df)


# In[13]:


# Record count before deduplication
before_count = rooms_incremental_df.count()

# Remove only completely identical rows
rooms_deduplicated_df = rooms_incremental_df.dropDuplicates()

# Record count after deduplication
after_count = rooms_deduplicated_df.count()

print("Records before:", before_count)
print("Records after:", after_count)
print("Exact duplicates removed:", before_count - after_count)


# In[14]:


remaining_duplicates = (
    rooms_deduplicated_df
    .groupBy("HotelID", "BusinessDate")
    .count()
    .filter(F.col("count") > 1)
)

print(
    "Remaining duplicate hotel-date keys:",
    remaining_duplicates.count()
)

display(remaining_duplicates)


# In[15]:


# Check for differences between the CSV date and folder date
date_mismatches = rooms_deduplicated_df.filter(
    F.col("BusinessDate").isNull() |
    F.col("FolderBusinessDate").isNull() |
    (F.col("BusinessDate") != F.col("FolderBusinessDate"))
)

print("Date mismatches:", date_mismatches.count())

display(date_mismatches)


# In[21]:


from pyspark.sql import functions as F

rooms_ready_df = (
    rooms_deduplicated_df
    .withColumn("RoomRevenue", F.col("RoomRevenue").cast("decimal(18,2)"))
    .withColumn("ADR_Source", F.col("ADR_Source").cast("decimal(18,2)"))
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("HotelID").isNull() |
            F.col("BusinessDate").isNull() |
            F.col("RoomRevenue").isNull() |
            (F.col("RoomsSold") < 0) |
            (F.col("AvailableRooms") < 0) |
            (F.col("RoomsSold") > F.col("AvailableRooms")) |
            (F.col("RoomRevenue") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
    .select(
        "BusinessDate",
        "HotelID",
        "RoomsSold",
        "AvailableRooms",
        "RoomRevenue",
        "ADR_Source",
        "IngestionDate",
        "SourceFileDate",
        "DataQualityStatus"
    )
)

rooms_ready_df.printSchema()
rooms_ready_df.groupBy("DataQualityStatus").count().show()
print("Prepared records:", rooms_ready_df.count())


# In[17]:


review_rooms_df = rooms_ready_df.filter(
    F.col("DataQualityStatus") == "REVIEW_REQUIRED"
)

display(
    review_rooms_df.orderBy("BusinessDate", "HotelID")
)


# In[18]:


quality_checks = {
    "Missing HotelID": F.col("HotelID").isNull(),
    "Missing BusinessDate": F.col("BusinessDate").isNull(),
    "Missing RoomRevenue": F.col("RoomRevenue").isNull(),
    "Negative RoomsSold": F.col("RoomsSold") < 0,
    "Negative AvailableRooms": F.col("AvailableRooms") < 0,
    "RoomsSold exceeds AvailableRooms": (
        F.col("RoomsSold") > F.col("AvailableRooms")
    ),
    "Negative RoomRevenue": F.col("RoomRevenue") < 0
}

for issue, condition in quality_checks.items():
    count = review_rooms_df.filter(condition).count()
    print(f"{issue}: {count}")


# In[19]:


display(
    rooms_deduplicated_df.select(
        "BusinessDate",
        "FolderBusinessDate",
        "SourceFilePath"
    ).limit(10)
)


# In[22]:


print("Total records:", rooms_ready_df.count())

print(
    "Missing BusinessDate:",
    rooms_ready_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

print(
    "Duplicate hotel-date keys:",
    rooms_ready_df
    .groupBy("HotelID", "BusinessDate")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

rooms_ready_df.groupBy("DataQualityStatus").count().show()

display(
    rooms_ready_df
    .orderBy("BusinessDate", "HotelID")
    .limit(10)
)


# In[24]:


from delta.tables import DeltaTable

target = DeltaTable.forName(
    spark,
    "LH_Hotel_Silver.dbo.silver_daily_rooms"
)

(
    target.alias("t")
    .merge(
        rooms_ready_df.alias("s"),
        """
        t.HotelID = s.HotelID
        AND t.BusinessDate = s.BusinessDate
        """
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("Rooms Silver MERGE completed.")


# In[27]:


import pyspark.sql.functions as F

silver_rooms_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_rooms"
)

print("Total Silver records:", silver_rooms_df.count())

print(
    "Missing BusinessDate:",
    silver_rooms_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

print(
    "Duplicate hotel-date keys:",
    silver_rooms_df
    .groupBy("HotelID", "BusinessDate")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

silver_rooms_df.groupBy("DataQualityStatus").count().show()

display(
    silver_rooms_df
    .orderBy("BusinessDate", "HotelID")
    .limit(10)
)


# In[28]:


print("Pending Rooms files:", pending_rooms_df.count())

print(
    "Distinct Rooms source files loaded:",
    rooms_incremental_df.select("SourceFilePath").distinct().count()
)

print(
    "Distinct business dates loaded:",
    rooms_ready_df.select("BusinessDate").distinct().count()
)


# In[32]:


from delta.tables import DeltaTable
from pyspark.sql import functions as F

control_target = DeltaTable.forName(
    spark,
    "control_file_processing"
)

processed_rooms_files = (
    pending_rooms_df
    .select("SourceFilePath")
    .distinct()
)

(
    control_target.alias("t")
    .merge(
        processed_rooms_files.alias("s"),
        """
        t.SourceFilePath = s.SourceFilePath
        AND t.SourceType = 'ROOMS'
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

print("Rooms control-table update completed.")

control_df = spark.read.table(
    "control_file_processing"
)

(
    control_df
    .filter(F.col("SourceType") == "ROOMS")
    .groupBy("ProcessingStatus")
    .count()
    .show()
)


# In[ ]:


notebookutils.session.stop()

