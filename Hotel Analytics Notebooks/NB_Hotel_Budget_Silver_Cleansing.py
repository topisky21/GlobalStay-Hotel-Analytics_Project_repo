#!/usr/bin/env python
# coding: utf-8

# ## NB_Hotel_Budget_Silver_Cleansing
# 
# null

# In[2]:


from pyspark.sql import functions as F

budget_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_budget/daily_budget.csv")
)


budget_df.show()


# In[3]:


budget_df.select(
    F.count("*").alias("TotalRecords"),
    F.sum(
        F.when(F.col("HotelID").isNull(), 1).otherwise(0)
    ).alias("MissingHotelIDs"),
    F.sum(
        F.when(F.col("BusinessDate").isNull(), 1).otherwise(0)
    ).alias("MissingBusinessDates"),
    F.sum(
        F.when(F.col("RoomBudget").isNull(), 1).otherwise(0)
    ).alias("MissingRoomBudgets"),
    F.sum(
        F.when(F.col("FBBudget").isNull(), 1).otherwise(0)
    ).alias("MissingFBBudgets")
).show()


# In[4]:


budget_df.select(
    F.sum(
        F.when(F.col("RoomBudget") < 0, 1).otherwise(0)
    ).alias("NegativeRoomBudgets"),
    F.sum(
        F.when(F.col("FBBudget") < 0, 1).otherwise(0)
    ).alias("NegativeFBBudgets")
).show()


# In[5]:


budget_df\
    .groupBy("BusinessDate", "HotelID") \
    .count() \
    .filter(F.col("count") > 1) \
    .show()


# In[6]:


budget_quality_df = (
    budget_df
    .dropDuplicates()
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("HotelID").isNull() |
            F.col("BusinessDate").isNull() |
            F.col("RoomBudget").isNull() |
            F.col("FBBudget").isNull() |
            (F.col("RoomBudget") < 0) |
            (F.col("FBBudget") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
)

budget_quality_df.show()


# In[7]:


budget_quality_df.groupBy("DataQualityStatus") \
    .count() \
    .show()


# In[8]:


(
    budget_quality_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_daily_budget")
)


# In[10]:


saved_budget_df = spark.read.table("silver_daily_budget")

print("Total records:", saved_budget_df.count())

saved_budget_df.groupBy("DataQualityStatus") \
    .count() \
    .show()
print(saved_budget_df.count())

