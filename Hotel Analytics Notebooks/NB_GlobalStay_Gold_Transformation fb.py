#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Gold_Transformation fb
# 
# New notebook

# In[1]:


from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


fb_silver_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_fb"
)





# In[2]:


gold_fb_df = (
    fb_silver_df
    .withColumn(
        "FBProfit",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            F.col("FBRevenue").isNotNull(),
            F.round(
                F.col("FBRevenue") - F.col("FBCost"),
                2
            )
        )
    )
    .withColumn(
        "FBProfitMargin",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            (F.col("FBRevenue") > 0),
            F.round(
                (
                    F.col("FBProfit") /
                    F.col("FBRevenue")
                ) * 100,
                2
            )
        )
    )
    .withColumn(
        "AverageSpendPerCover",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            (F.col("Covers") > 0),
            F.round(
                F.col("FBRevenue") / F.col("Covers"),
                2
            )
        )
    )
)



# In[3]:


(
    gold_fb_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("LH_Hotel_Gold.dbo.gold_daily_fb")
)


