#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Gold_Transformation Sales
# 
# New notebook

# In[2]:


from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType



sales_silver_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_sales"
)






# In[3]:


gold_sales_df = (
    sales_silver_df
    .withColumn(
        "BusinessDate",
        F.to_date("BusinessDate")
    )
    .withColumn(
        "SalesRevenue",
        F.col("SalesRevenue").cast("decimal(18,2)")
    )
    .withColumn(
        "IngestionDate",
        F.to_date("IngestionDate")
    )
    .withColumn(
        "SourceFileDate",
        F.to_date("SourceFileDate")
    )
)



# In[4]:


print("Total records:", gold_sales_df.count())

print(
    "Distinct hotels:",
    gold_sales_df.select("HotelID").distinct().count()
)

print(
    "Distinct segments:",
    gold_sales_df.select("Segment").distinct().count()
)

print(
    "Missing SalesRevenue:",
    gold_sales_df.filter(
        F.col("SalesRevenue").isNull()
    ).count()
)

gold_sales_df.groupBy(
    "DataQualityStatus"
).count().show()

gold_sales_df.groupBy(
    "Segment"
).agg(
    F.count("*").alias("RecordCount"),
    F.sum("SalesRevenue").alias("TotalSalesRevenue")
).show()

(
    gold_sales_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("LH_Hotel_Gold.dbo.gold_daily_sales")
)

saved_gold_sales_df = spark.read.table("LH_Hotel_Gold.dbo.gold_daily_sales")

print("Gold Sales records:", saved_gold_sales_df.count())

saved_gold_sales_df.groupBy(
    "DataQualityStatus"
).count().show()

