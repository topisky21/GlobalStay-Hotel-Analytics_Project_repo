#!/usr/bin/env python
# coding: utf-8

# ## NB_Hotel_Sales_Silver_Cleansing
# 
# null

# In[3]:


from pyspark.sql import functions as F

sales_df = (
    spark.read
        .option("header", "true")
        .option("infershema", "true")
        .csv("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_sales/daily_sales.csv")
)

sales_df.show()


# In[4]:


sales_df.select(
    F.count("*").alias("TotalRecords"),
    F.sum(
        F.when(F.col("HotelID").isNull(), 1).otherwise(0)
    ).alias("MissingHotelIDs"),
    F.sum(
        F.when(F.col("BusinessDate").isNull(), 1).otherwise(0)
    ).alias("MissingBusinessDates"),
    F.sum(
        F.when(F.col("Segment").isNull(), 1).otherwise(0)
    ).alias("MissingSegments"),
    F.sum(
        F.when(F.col("SalesRevenue").isNull(), 1).otherwise(0)
    ).alias("MissingSalesRevenue")
).show()


# In[5]:


sales_df.filter(
    F.col("SalesRevenue") < 0
).show()


# In[6]:


sales_df.groupBy(
    "BusinessDate",
    "HotelID",
    "Segment"
).count().filter(
    F.col("count") > 1
).show()


# In[7]:


sales_clean_df = (
    sales_df
    .withColumn(
        "BusinessDate",
        F.coalesce(
            F.to_date("BusinessDate", "yyyy-MM-dd"),
            F.to_date("BusinessDate", "dd/MM/yyyy")
        )
    )
)

sales_clean_df.show()


# In[8]:


sales_clean_df.select(
    F.count("*").alias("TotalRecords"),
    F.sum(
        F.when(F.col("BusinessDate").isNull(), 1).otherwise(0)
    ).alias("InvalidBusinessDates"),
    F.countDistinct("BusinessDate").alias("DistinctBusinessDates")
).show()

sales_clean_df.printSchema()


# In[9]:


sales_typed_df = (
    sales_clean_df
    .withColumn(
        "SalesRevenue",
        F.col("SalesRevenue").cast("decimal(18,2)")
    )
    .withColumn(
        "IngestionDate",
        F.to_date("IngestionDate", "yyyy-MM-dd")
    )
    .withColumn(
        "SourceFileDate",
        F.to_date("SourceFileDate", "yyyy-MM-dd")
    )
)

sales_typed_df.printSchema()


# In[10]:


sales_typed_df.select(
    F.count("*").alias("TotalRecords"),
    F.sum(
        F.when(F.col("SalesRevenue").isNull(), 1).otherwise(0)
    ).alias("MissingSalesRevenue"),
    F.sum(
        F.when(F.col("IngestionDate").isNull(), 1).otherwise(0)
    ).alias("InvalidIngestionDates"),
    F.sum(
        F.when(F.col("SourceFileDate").isNull(), 1).otherwise(0)
    ).alias("InvalidSourceFileDates")
).show()


# In[11]:


sales_quality_df = (
    sales_typed_df.dropDuplicates()
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("BusinessDate").isNull() |
            F.col("HotelID").isNull() |
            F.col("Segment").isNull() |
            F.col("SalesRevenue").isNull() |
            (F.col("SalesRevenue") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
)



# In[12]:


sales_quality_df.groupBy("DataQualityStatus") \
    .count() \
    .show()


# In[13]:


(
    sales_quality_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_daily_sales")
)


# In[14]:


saved_sales_df = spark.read.table("silver_daily_sales")

print("Total records:", saved_sales_df.count())

saved_sales_df.groupBy("DataQualityStatus") \
    .count() \
    .show()

saved_sales_df.printSchema()

