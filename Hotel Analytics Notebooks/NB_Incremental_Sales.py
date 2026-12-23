#!/usr/bin/env python
# coding: utf-8

# ## NB_Incremental_Sales
# 
# New notebook

# In[22]:


from notebookutils import mssparkutils
from datetime import datetime

root_path = "Files/incoming/daily"

date_folders = mssparkutils.fs.ls(root_path)

sales_files = []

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
        if file.name == "daily_sales.csv":
            sales_files.append({
                "SourceFilePath": file.path,
                "BusinessDate": business_date,
                "SourceType": "SALES",
                "FileSizeBytes": int(file.size),
                "LastModified": datetime.fromtimestamp(
                    file.modifyTime / 1000
                )
            })



print("Sales files discovered:", len(sales_files))


# In[23]:


from pyspark.sql import functions as F
sales_new_df = spark.createDataFrame(sales_files)

sales_new_df = (
    sales_new_df
    .withColumn("ProcessingStatus", F.lit("PENDING"))
    .withColumn("ProcessedAt", F.lit(None).cast("timestamp"))
    .withColumn("ErrorMessage", F.lit(None).cast("string"))
)

control_df = spark.table("control_file_processing")

unregistered_sales_df = (
    sales_new_df.alias("new")
    .join(
        control_df.select("SourceFilePath").alias("existing"),
        on="SourceFilePath",
        how="left_anti"
    )
)

(
    unregistered_sales_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("control_file_processing")
)

print(
    "New Sales files registered:",
    unregistered_sales_df.count()
)

spark.table("control_file_processing") \
    .filter(F.col("SourceType") == "SALES") \
    .groupBy("ProcessingStatus") \
    .count() \
    .show()


# In[24]:


sales_pending_df = (
    spark.table("control_file_processing")
    .filter(
        (F.col("SourceType") == "SALES") &
        (F.col("ProcessingStatus") == "PENDING")
    )
    .select(
        "SourceFilePath",
        "BusinessDate",
        "FileSizeBytes",
        "LastModified"
    )
)

sales_pending_paths = [
    row["SourceFilePath"]
    for row in sales_pending_df.collect()
]

sales_incremental_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(sales_pending_paths)
    .withColumn("SourceFilePath", F.input_file_name())
)

print("Pending Sales files:", sales_pending_df.count())
print("Total incoming Sales records:", sales_incremental_df.count())

sales_incremental_df.printSchema()

display(sales_incremental_df.limit(10))


# In[25]:


# Inspect distinct BusinessDate formats
sales_incremental_df.select(
    "BusinessDate"
).distinct().show(20, False)

# Check exact duplicates
print(
    "Total records:",
    sales_incremental_df.count()
)

print(
    "Exact duplicate records:",
    sales_incremental_df.count()
    - sales_incremental_df.dropDuplicates().count()
)

# Check duplicate business keys
sales_incremental_df.groupBy(
    "HotelID",
    "BusinessDate",
    "Segment"
).count().filter(
    F.col("count") > 1
).show(20, False)

# Check missing critical fields
sales_incremental_df.select(
    F.count(F.when(F.col("HotelID").isNull(), 1)).alias("Missing_HotelID"),
    F.count(F.when(F.col("BusinessDate").isNull(), 1)).alias("Missing_BusinessDate"),
    F.count(F.when(F.col("Segment").isNull(), 1)).alias("Missing_Segment"),
    F.count(F.when(F.col("SalesRevenue").isNull(), 1)).alias("Missing_SalesRevenue")
).show()

# Check negative revenue
sales_incremental_df.filter(
    F.col("SalesRevenue") < 0
).count()


# In[26]:


#Identify the six problematic ideas
sales_date_issues_df = (
    sales_incremental_df
    .withColumn(
        "ParsedBusinessDate",
        F.to_date(
            F.col("BusinessDate"),
            "yyyy-MM-dd"
        )
    )
    .filter(
        F.col("ParsedBusinessDate").isNull()
    )
    .select(
        "BusinessDate",
        "HotelID",
        "Segment",
        "SalesRevenue",
        "SourceFilePath"
    )
)

print(
    "Records with unparsed dates:",
    sales_date_issues_df.count()
)

display(sales_date_issues_df)


# In[27]:


sales_ready_df = (
    sales_incremental_df
    .dropDuplicates()
    .withColumn(
        "BusinessDate",
        F.coalesce(
            F.to_date(
                F.col("BusinessDate"),
                "yyyy-MM-dd"
            ),
            F.to_date(
                F.col("BusinessDate"),
                "dd/MM/yyyy"
            ),
        )
    )
    .withColumn(
        "SalesRevenue",
        F.col("SalesRevenue").cast("decimal(18,2)")
    )
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("HotelID").isNull() |
            F.col("BusinessDate").isNull() |
            F.col("Segment").isNull() |
            F.col("SalesRevenue").isNull() |
            (F.col("SalesRevenue") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
    .select(
        "BusinessDate",
        "HotelID",
        "Segment",
        "SalesRevenue",
        "IngestionDate",
        "SourceFileDate",
        "DataQualityStatus"
    )
)

print("Prepared Sales records:", sales_ready_df.count())

sales_ready_df.groupBy(
    "DataQualityStatus"
).count().show()


print(
    "Invalid or unparsed BusinessDate values:",
    sales_ready_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)
print("New Silver Table")
sales_ready_df.printSchema()

# Inspect existing Silver target schema
print("Existing Silver Table")
spark.table("LH_Hotel_Silver.dbo.silver_daily_sales").printSchema()


# In[28]:


from delta.tables import DeltaTable

silver_sales_table = DeltaTable.forName(
    spark,
    "LH_Hotel_Silver.dbo.silver_daily_sales"
)

(
    silver_sales_table.alias("t")
    .merge(
        sales_ready_df.alias("s"),
        """
        t.HotelID = s.HotelID
        AND t.BusinessDate = s.BusinessDate
        AND t.Segment = s.Segment
        """
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("sales merge complete")


# In[29]:


sales_silver_df = spark.table("LH_Hotel_Silver.dbo.silver_daily_sales")

print("Total Silver records:", sales_silver_df.count())

print(
    "Missing BusinessDate:",
    sales_silver_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

print(
    "Duplicate Sales business keys:",
    sales_silver_df.groupBy(
        "HotelID",
        "BusinessDate",
        "Segment"
    ).count().filter(
        F.col("count") > 1
    ).count()
)

sales_silver_df.groupBy(
    "DataQualityStatus"
).count().show()

print(
    "Distinct source files loaded:",
    sales_incremental_df.select(
        "SourceFilePath"
    ).distinct().count()
)

print(
    "Distinct business dates:",
    sales_silver_df.select(
        "BusinessDate"
    ).distinct().count()
)


# In[31]:


#Update Sales Successfully loaded files into control table

from delta.tables import DeltaTable
from pyspark.sql import functions as F

control_table = DeltaTable.forName(
    spark,
    "control_file_processing"
)

(
    control_table.alias("t")
    .merge(
        sales_pending_df.alias("s"),
        """
        t.SourceFilePath = s.SourceFilePath
        AND t.SourceType = 'SALES'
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

(
    spark.table("control_file_processing") 
    .filter(F.col("SourceType") == "SALES") 
    .groupBy("ProcessingStatus") 
    .count() 
    .show()
)


# In[ ]:


notebookutils.session.stop()

