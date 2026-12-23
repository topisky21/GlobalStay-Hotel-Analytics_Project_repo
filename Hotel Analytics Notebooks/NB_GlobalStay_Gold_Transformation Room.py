#!/usr/bin/env python
# coding: utf-8

# ## NB_GlobalStay_Gold_Transformation Room
# 
# New notebook

# In[ ]:


from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

rooms_silver_df = spark.read.table(
    "LH_Hotel_Silver.dbo.silver_daily_rooms"
)
gold_rooms_df = (
    rooms_silver_df
    .withColumn(
        "ADR_Calculated",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            (F.col("RoomsSold") > 0),
            F.round(
                F.col("RoomRevenue") / F.col("RoomsSold"),
                2
            )
        )
    )
    .withColumn(
        "Occupancy_Percentage",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            (F.col("AvailableRooms") > 0),
            F.round(
                (F.col("RoomsSold") / F.col("AvailableRooms")) * 100,
                2
            )
        )
    )
    .withColumn(
        "RevPAR",
        F.when(
            (F.col("DataQualityStatus") == "VALID") &
            (F.col("AvailableRooms") > 0),
            F.round(
                F.col("RoomRevenue") / F.col("AvailableRooms"),
                2
            )
        )
    )
)

(
    gold_rooms_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("LH_Hotel_Gold.dbo.gold_daily_rooms")
)

