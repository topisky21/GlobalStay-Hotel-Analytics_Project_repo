#!/usr/bin/env python
# coding: utf-8

# ## NB_Hotel_Expenses_Silver_Cleansing
# 
# null

# In[3]:


from pyspark.sql import functions as F

expenses_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_expenses")
)

expenses_df.show()


# In[4]:


expenses_df.select(
    F.count("*").alias("TotalRecords"),
    F.sum(
        F.when(F.col("BusinessDate").isNull(), 1).otherwise(0)
    ).alias("MissingBusinessDates"),
    F.sum(
        F.when(F.col("HotelID").isNull(), 1).otherwise(0)
    ).alias("MissingHotelIDs"),
    F.sum(
        F.when(F.col("Department").isNull(), 1).otherwise(0)
    ).alias("MissingDepartments"),
    F.sum(
        F.when(F.col("ActualCost").isNull(), 1).otherwise(0)
    ).alias("MissingActualCosts")
).show()


# In[5]:


expenses_df.show(100, truncate=False)


# In[8]:


expenses_df.groupBy(
    "BusinessDate",
    "HotelID",
    "Department",
    "ActualCost",
    "IngestionDate",
    "SourceFileDate"
).count().filter(
    F.col("count") > 1
).show(truncate=False)

expenses_deduplicated_df = expenses_df.dropDuplicates()

print("Original records:", expenses_df.count())
print("Records after deduplication:", expenses_deduplicated_df.count())
print("Records removed:", expenses_df.count() - expenses_deduplicated_df.count())


# In[9]:


expenses_deduplicated_df.filter(
    F.col("ActualCost") < 0
).show(truncate=False)


# In[10]:


expenses_typed_df = (
    expenses_deduplicated_df
    .withColumn(
        "BusinessDate",
        F.to_date("BusinessDate", "yyyy-MM-dd")
    )
    .withColumn(
        "IngestionDate",
        F.to_date("IngestionDate", "yyyy-MM-dd")
    )
    .withColumn(
        "SourceFileDate",
        F.to_date("SourceFileDate", "yyyy-MM-dd")
    )
    .withColumn(
        "ActualCost",
        F.col("ActualCost").cast("decimal(18,2)")
    )
)

expenses_typed_df.printSchema()


# In[11]:


expenses_typed_df.select(
    F.count("*").alias("TotalRecords"),
    F.sum(
        F.when(F.col("BusinessDate").isNull(), 1).otherwise(0)
    ).alias("InvalidBusinessDates"),
    F.sum(
        F.when(F.col("IngestionDate").isNull(), 1).otherwise(0)
    ).alias("InvalidIngestionDates"),
    F.sum(
        F.when(F.col("SourceFileDate").isNull(), 1).otherwise(0)
    ).alias("InvalidSourceFileDates"),
    F.sum(
        F.when(F.col("ActualCost").isNull(), 1).otherwise(0)
    ).alias("InvalidActualCosts")
).show()


# In[12]:


expenses_quality_df = (
    expenses_typed_df
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("BusinessDate").isNull() |
            F.col("HotelID").isNull() |
            F.col("Department").isNull() |
            F.col("ActualCost").isNull() |
            (F.col("ActualCost") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
)

expenses_quality_df.groupBy(
    "DataQualityStatus"
).count().show()


# In[13]:


(
    expenses_quality_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_daily_expenses")
)


# In[14]:


saved_expenses_df = spark.read.table("silver_daily_expenses")

print("Saved records:", saved_expenses_df.count())

saved_expenses_df.groupBy(
    "DataQualityStatus"
).count().show()

