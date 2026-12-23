#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Gold_Transformation Expenses
# 
# New notebook

# In[ ]:


from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


expenses_silver_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_expenses"
)




# In[ ]:


gold_expenses_df = (
    expenses_silver_df
    .withColumn(
        "BusinessDate",
        F.to_date("BusinessDate")
    )
    .withColumn(
        "HotelID",
        F.col("HotelID").cast("string")
    )
    .withColumn(
        "Department",
        F.col("Department").cast("string")
    )
    .withColumn(
        "ActualCost",
        F.col("ActualCost").cast("decimal(18,2)")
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

gold_expenses_df.show()

print("Total records:", gold_expenses_df.count())

print(
    "Missing ActualCost:",
    gold_expenses_df.filter(
        F.col("ActualCost").isNull()
    ).count()
)

print(
    "Negative costs:",
    gold_expenses_df.filter(
        F.col("ActualCost") < 0
    ).count()
)

print(
    "Total expenses:",
    gold_expenses_df.agg(
        F.sum("ActualCost").alias("TotalActualCost")
    ).first()["TotalActualCost"]
)

gold_expenses_df.groupBy(
    "DataQualityStatus"
).count().show()


# In[ ]:


(
    gold_expenses_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("LH_Hotel_Gold.dbo.gold_daily_expenses")
)


