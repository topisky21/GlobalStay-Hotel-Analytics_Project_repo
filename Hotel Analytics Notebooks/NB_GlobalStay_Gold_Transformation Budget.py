#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Gold_Transformation Budget
# 
# New notebook

# In[1]:


from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType



budget_silver_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_budget"
)






# In[2]:


gold_budget_df = (
    budget_silver_df
    .withColumn(
        "BusinessDate",
        F.to_date("BusinessDate")
    )
    .withColumn(
        "RoomBudget",
        F.col("RoomBudget").cast("decimal(18,2)")
    )
    .withColumn(
        "FBBudget",
        F.col("FBBudget").cast("decimal(18,2)")
    )
    .withColumn(
        "TotalBudget",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            F.col("RoomBudget").isNotNull() &
            F.col("FBBudget").isNotNull(),
            F.round(
                F.col("RoomBudget") + F.col("FBBudget"),
                2
            )
        )
    )
)

gold_budget_df.show()


# In[3]:


(
    gold_budget_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("LH_Hotel_Gold.dbo.gold_daily_budget")
)


