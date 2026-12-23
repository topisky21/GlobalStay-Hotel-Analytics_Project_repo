#!/usr/bin/env python
# coding: utf-8

# ## NB_Hotel_FB_Silver_Cleansing
# 
# null

# In[1]:


from pyspark.sql import functions as F

fb_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_fb/daily_fb.csv")
)

fb_df.show()


# In[ ]:


fb_df.select(
    F.sum(
        F.when(F.col("FBRevenue") < 0, 1).otherwise(0)
    ).alias("NegativeRevenueRecords"),
    F.sum(
        F.when(F.col("FBCost") < 0, 1).otherwise(0)
    ).alias("NegativeCostRecords"),
    F.sum(
        F.when(F.col("Covers") < 0, 1).otherwise(0)
    ).alias("NegativeCoversRecords")
).show()


# In[ ]:


fb_quality_df = (
    fb_df.dropDuplicates()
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
)

display(fb_quality_df)


# In[ ]:


(
    fb_quality_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_daily_fb")
)


# In[ ]:


saved_fb_df = spark.read.table("silver_daily_fb")

print("Total records:", saved_fb_df.count())

saved_fb_df.groupBy("DataQualityStatus") \
    .count() \
    .show()

