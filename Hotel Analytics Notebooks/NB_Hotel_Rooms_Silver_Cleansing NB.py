#!/usr/bin/env python
# coding: utf-8

# ## NB_Hotel_Rooms_Silver_Cleansing NB
# 
# null

# In[3]:


from pyspark.sql import functions as F

rooms_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/*/daily_rooms.csv")
)

rooms_df.show()


# In[2]:


rooms_deduplicated_df = rooms_df.dropDuplicates()

print("Original records:", rooms_df.count())
print("After deduplication:", rooms_deduplicated_df.count())
print(
    "Duplicates removed:",
    rooms_df.count() - rooms_deduplicated_df.count()
)


# In[3]:


rooms_typed_df = (
    rooms_deduplicated_df
    .withColumn("BusinessDate", F.col("BusinessDate").cast("date"))
    .withColumn("HotelID", F.col("HotelID").cast("string"))
    .withColumn("RoomsSold", F.col("RoomsSold").cast("int"))
    .withColumn("AvailableRooms", F.col("AvailableRooms").cast("int"))
    .withColumn("RoomRevenue", F.col("RoomRevenue").cast("decimal(18,2)"))
    .withColumn("ADR_Source", F.col("ADR_Source").cast("decimal(18,2)"))
    .withColumn("IngestionDate", F.col("IngestionDate").cast("date"))
    .withColumn("SourceFileDate", F.col("SourceFileDate").cast("date"))
)

rooms_typed_df.printSchema()


# In[4]:


rooms_quality_df = (
    rooms_typed_df
    .withColumn(
        "DataQualityStatus",
        F.when(
            F.col("BusinessDate").isNull() |
            F.col("HotelID").isNull() |
            F.col("RoomsSold").isNull() |
            F.col("AvailableRooms").isNull() |
            F.col("RoomRevenue").isNull() |
            (F.col("RoomsSold") < 0) |
            (F.col("AvailableRooms") < 0) |
            (F.col("RoomsSold") > F.col("AvailableRooms")) |
            (F.col("RoomRevenue") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
)

rooms_quality_df.groupBy(
    "DataQualityStatus"
).count().show()


# In[5]:


(
    rooms_quality_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_daily_rooms")
)


# In[6]:


saved_rooms_df = spark.read.table("silver_daily_rooms")

print("Saved records:", saved_rooms_df.count())

saved_rooms_df.groupBy(
    "DataQualityStatus"
).count().show()


# In[5]:


rooms_full_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/*/daily_rooms.csv")
)

print("Total records:", rooms_full_df.count())

rooms_full_df.select(
    F.min("BusinessDate").alias("FirstBusinessDate"),
    F.max("BusinessDate").alias("LastBusinessDate"),
    F.countDistinct("BusinessDate").alias("DistinctDates")
).show()

