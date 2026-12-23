#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Gold_Transformation DimTable
# 
# New notebook

# In[1]:


from pyspark.sql.functions import *

hotel_master_silver_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_hotel_master"
)

print("Hotel Master records:", hotel_master_silver_df.count())




gold_dim_hotel_df = (
    hotel_master_silver_df
    .select(
        "HotelID",
        "HotelName",
        "City",
        "Country",
        "AvailableRooms"
    )
    .dropDuplicates(["HotelID"])
)

gold_dim_hotel_df.show()

print("Total hotels:", gold_dim_hotel_df.count())

print(
    "Distinct HotelIDs:",
    gold_dim_hotel_df.select("HotelID").distinct().count()
)

print(
    "Missing HotelIDs:",
    gold_dim_hotel_df.filter(
        col("HotelID").isNull()
    ).count()
)

print(
    "Missing Hotel Names:",
    gold_dim_hotel_df.filter(
        col("HotelName").isNull()
    ).count()
)


# In[2]:


(
    gold_dim_hotel_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("LH_Hotel_Gold.dbo.gold_dim_hotel")
)

saved_gold_dim_hotel_df = spark.read.table("LH_Hotel_Gold.dbo.gold_dim_hotel")

print(
    "Gold Hotel Dimension records:",
    saved_gold_dim_hotel_df.count()
)

saved_gold_dim_hotel_df.show()

