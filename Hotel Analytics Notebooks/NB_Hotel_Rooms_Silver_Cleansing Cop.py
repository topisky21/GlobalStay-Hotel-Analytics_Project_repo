#!/usr/bin/env python
# coding: utf-8

# ## NB_Hotel_Rooms_Silver_Cleansing Cop
# 
# New notebook

# In[1]:


# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql.functions import *

df = (
    spark.read
        .format("csv")
        .option("header", "true")
        .option("inferschema", "true")
        .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_rooms/daily_rooms.csv")
)

display(df)
print("total records", df.count())
print("unique hotels", df.select("HotelID").distinct().count())


# In[ ]:


# Group records by hotel and business date
duplicate_df = (
    df
    .groupBy("BusinessDate", "HotelID")
    .count()
    .filter(col("count")>1)
    
)

display(duplicate_df)
room_df_deduplicated = df.dropDuplicates()
print("records after removing duplicates:", room_df_deduplicated.count())




# In[ ]:


negative_room_df = (
    room_df_deduplicated
        .filter(col("RoomRevenue")<0)
)

display(negative_room_df)


# 

# In[ ]:


rooms_quality_df = (
room_df_deduplicated
    .withColumn(
        "DataQualitySattus",
        when(
            col("RoomRevenue")<0,
            "Review Required"
        )
            .otherwise("Valid")
    )

)

display(rooms_quality_df)
print("total records:", rooms_quality_df.count())
print("total unique hotels and business dates:", 
       rooms_quality_df
        .select("BusinessDate", "HotelID")
        .count()
)
print("Review Required records:", 
       rooms_quality_df
        .filter(col("DataQualitySattus") =="Review Required")
        .count()
)

print("Valid Records:", 
       rooms_quality_df
        .filter(col("DataQualitySattus") =="Valid")
        .count()
)

rooms_quality_df.write.format("delta").saveAsTable("silver_daily_rooms")

print("Silver daily rooms table created successfully")


# In[ ]:


silver_daily_rooms_df = spark.read.table("silver_daily_rooms")

display(silver_daily_rooms_df)


# In[ ]:


silver_quality_df = (
    silver_daily_rooms_df
        .groupBy("HotelID", "DataQualitySattus")
        .agg(
            count("*").alias("Total_Records"),
            sum("RoomRevenue").alias("Total_Room_Revenue"),
            
        )
        .orderBy(col("Total_Room_Revenue").desc())

)

display(silver_quality_df)


# In[ ]:


from pyspark.sql import functions as F

def clean_hotel_rooms(df):

    # Remove exact duplicate records
    cleaned_df = df.dropDuplicates()

    # Add data quality status
    cleaned_df = cleaned_df.withColumn(
        "DataQualityStatus",
        F.when(
            F.col("RoomRevenue") < 0,
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )

    return cleaned_df


# Apply the function to our rooms dataset
silver_rooms_reusable_df = clean_hotel_rooms(df)

display(silver_rooms_reusable_df)


# In[ ]:


from pyspark.sql.functions import col, when

def clean_hotel_rooms(df):

    # Step 1: Remove exact duplicate records
    cleaned_df = df.dropDuplicates()

    # Step 2: Apply data-quality checks
    cleaned_df = cleaned_df.withColumn(
        "DataQualityStatus",
        when(
            (col("HotelID").isNull()) |
            (col("BusinessDate").isNull()) |
            (col("RoomRevenue").isNull()) |
            (col("RoomsSold") < 0) |
            (col("AvailableRooms") < 0) |
            (col("RoomsSold") > col("AvailableRooms")) |
            (col("RoomRevenue") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )

    # Step 3: Return the cleaned DataFrame
    return cleaned_df



silver_rooms_test_df = clean_hotel_rooms(df)

print("Total records:", silver_rooms_test_df.count())

display(silver_rooms_test_df)

(
    silver_rooms_test_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteschema", "true")
    .saveAsTable("silver_daily_rooms")
)

print("Silver table updated successfully.")


# In[ ]:


saved_silver_df = spark.read.table("silver_daily_rooms")

print("Total records:", saved_silver_df.count())

display(saved_silver_df)


# In[12]:


fb_df = (
    spark.read
        .format("csv")
        .option("header", "true")
        .option("inferschema", "true")
        .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_fb/daily_fb.csv")
)

print("total row count:", fb_df.count())
display(fb_df.columns)


# In[13]:


from pyspark.sql.functions import *

missing_fb_df = (
    fb_df.filter(
        col("BusinessDate").isNull() |
        col("HotelID").isNull()|
        col("FBRevenue").isNull() |
        col("FBCost").isNull() |
        col("Covers").isNull()
    )
)

display(missing_fb_df.select(
    "BusinessDate",
    "HotelID",
    "FBRevenue",
    "FBCost",
    "Covers"
))


# In[14]:


invalid_fb_df = fb_df.filter(
    (col("FBRevenue") < 0) |
    (col("FBCost") < 0) |
    (col("Covers") < 0)
)

display(invalid_fb_df)


# In[15]:


duplicate_fb_df =(
    fb_df
    .groupby("BusinessDate","HotelID")
    .count()
    .filter(col("count")>1)
)


display(duplicate_fb_df)


# In[16]:


fb_quality_df = (
    fb_df
        .withColumn(
            "DataQualityStatus",
            when(
                (col("BusinessDate").isNull()) |
                (col("HotelID").isNull())|
                (col("FBRevenue").isNull()) |
                (col("FBCost").isNull()) |
                (col("Covers").isNull())|
                (col("FBRevenue") < 0) |
                (col("FBCost") < 0) |
                (col("Covers") < 0),
                "Review Required"
            ).otherwise("Valid")
            
        )   
        )

    
display(fb_quality_df)


fb_quality_df.write.format("delta").mode("overwrite").saveAsTable("silver_daily_fb")
print("saved to silver LH")


# In[17]:


budget_df = (
    spark.read
        .format("csv")
        .option("header", "true")
        .option("infermaschema", "true")
        .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_budget/daily_budget.csv")
)

display(budget_df.columns)


# In[18]:


missing_budget_fb = budget_df.filter(
    (col("BusinessDate").isNull()) |
    (col("HotelID").isNull()) |
    (col("RoomBudget").isNull()) |
    (col("FBBudget").isNull()) 
)

display(missing_budget_fb)


# In[19]:


negative_budget_df = budget_df.filter(
    (col("RoomBudget")<0) |
    (col("FBBudget")<0) 
)

display(negative_budget_df)


# In[20]:


duplicate_budget_df = (
    budget_df
        .groupBy("BusinessDate","HotelID")
        .count()
        .filter(col("count")>1)
)

display(duplicate_budget_df)


# In[21]:


quality_budget_df = (
    budget_df
        .withColumn(
            "DataQualityStatus",
            when(
                (col("BusinessDate").isNull()) |
                (col("HotelID").isNull()) |
                (col("RoomBudget").isNull()) |
                (col("FBBudget").isNull()) |
                (col("RoomBudget")<0) |
                (col("FBBudget")<0),
                "Review Required"
            ).otherwise("Valid")
        )
)

display(quality_budget_df)

quality_budget_df.write.format("delta").mode("overwrite").saveAsTable("silver_daily_budget")

print("budget saved to silver LH")


# In[22]:


sales_df = (
    spark.read
        .format("csv")
        .option("header", "true")
        .option("inferschema", "true")
        .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_sales/daily_sales.csv")
)
print("total records", sales_df.count())
display(sales_df.columns)


# In[23]:


missing_Sales_df = (
    sales_df
        .filter(
            (col("BusinessDate").isNull()) |
            (col("HotelID").isNull()) |
            (col("Segment").isNull()) |
            (col("SalesRevenue").isNull()) 
        )
)

display(missing_Sales_df)


# In[24]:


negative_sales_df = (
    sales_df
        .filter(col("SalesRevenue")<0)
)

display(negative_sales_df)


# In[25]:


duplicate_sales_df = (
    sales_df
        .groupBy("BusinessDate","HotelID", "Segment")
        .count()
        .filter(col("count")>1)
)

display(duplicate_sales_df)


# In[26]:


quality_sales_df =(
    sales_df
        .withColumn(
            "DataQualityStatus",
            when(
                (col("BusinessDate").isNull()) |
                (col("HotelID").isNull()) |
                (col("Segment").isNull()) |
                (col("SalesRevenue").isNull()) |
                (col("SalesRevenue")<0),
                "Review Required"
            ).otherwise("Valid")
        )
)

display(quality_sales_df)
quality_sales_df.write.format("delta").mode("overwrite").saveAsTable("silver_daily_sales")


# In[27]:


expenses_df = (
    spark.read
        .format("csv")
        .options(header = "true", inferSchema = "true")
        .load("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/daily/daily_expenses/daily_expenses.csv")
)

print("total rows:", expenses_df.count())
display(expenses_df.columns)


# In[28]:


missing_expenses_df = (
    expenses_df
        .filter(
            (col("BusinessDate").isNull()) |
            (col("HotelID").isNull()) |
            (col("Department").isNull()) |
            (col("ActualCost").isNull()) 
        )
)

display(missing_expenses_df)


# In[29]:


negative_expenses_df = (
    expenses_df
        .filter(
            col("ActualCost")<1
        )
)

display(negative_expenses_df)


# In[30]:


duplicate_expenses_df = (
    expenses_df
        .groupBy("BusinessDate","HotelID","Department")
        .count()
        .filter(col("count")>1)
)

display(duplicate_expenses_df)

deduplicated_expenses_df = expenses_df.dropDuplicates()

print("total records expenses data:", expenses_df.count())
display(deduplicated_expenses_df)


# In[31]:


duplicate_expense_details_df = (
    expenses_df
    .filter(
        (col("BusinessDate") == "2025-11-17") &
        (col("HotelID") == "H005") &
        (col("Department") == "Utilities")
    )
)

display(duplicate_expense_details_df)
duplicate_expense_details_df.show(truncate=False)


# In[32]:


# run quality test to flag negatives and missing values
expenses_quality_df = (
    deduplicated_expenses_df
    .withColumn(
        "DataQualityStatus",
        when(
            (col("BusinessDate").isNull()) |
            (col("HotelID").isNull()) |
            (col("Department").isNull()) |
            (col("ActualCost").isNull()) |
            (col("ActualCost") < 0),
            "REVIEW_REQUIRED"
        ).otherwise("VALID")
    )
)

display(expenses_quality_df.groupBy("DataQualityStatus").count())
expenses_quality_df.write.format("delta").mode("overwrite").saveAsTable("silver_daily_expenses")
print("saved successfully")


# In[33]:


hotel_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("abfss://GlobalStay_Hotel_Analytics@onelake.dfs.fabric.microsoft.com/LH_Hotel_Bronze.Lakehouse/Files/incoming/lookup/hotel_master.csv")
)

print("Total hotels:", hotel_df.count())

print(hotel_df.count())
display(hotel_df.columns)


# In[34]:


from pyspark.sql.functions import *

hotel_missing_df = hotel_df.filter(
    (col("HotelID").isNull()) |
    (col("HotelName").isNull()) |
    (col("City").isNull()) |
    (col("Country").isNull()) |
    col("AvailableRooms").isNull() 
)

print("Records with missing values:", hotel_missing_df.count())

display(hotel_missing_df)


# In[35]:


duplicate_hotels_df = (
    hotel_df
    .groupBy("HotelID")
    .count()
    .filter(col("count") > 1)
)

print("Duplicate HotelIDs:", duplicate_hotels_df.count())

display(duplicate_hotels_df)


# In[36]:


invalid_capacity_df = hotel_df.filter(
    col("AvailableRooms") <= 0
)

print("Hotels with invalid room capacity:", invalid_capacity_df.count())

display(invalid_capacity_df)


# In[37]:


(
    hotel_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver_hotel_master")
)


# In[4]:


from pyspark.sql.functions import *

rooms_silver_df = spark.read.table("silver_daily_rooms")
rooms_gold_metrics_df = (
    rooms_silver_df
    .withColumn(
        "ADR_Calculated",
        when(
            (col("RoomsSold") > 0) &
            (col("DataQualityStatus") == "VALID"),
            (col("RoomRevenue")) / (col("RoomsSold"))
        )
    )
    .withColumn(
        "Occupancy_Percentage",
        when(
            (col("AvailableRooms") > 0) &
            (col("DataQualityStatus") == "VALID"),
            round(((col("RoomsSold") / col("AvailableRooms")) * 100),2)
        )
    )
    .withColumn(
        "RevPar",
        when(
            (col("AvailableRooms") > 0) &
            (col("DataQualityStatus") == "VALID"),
            round((col("RoomRevenue") / col("AvailableRooms")),2)
        )
    )
)

rooms_gold_metrics_df.select(
    "HotelID",
    "ADR_Calculated",
    "Occupancy_Percentage",
    "RevPAR",
    "DataQualityStatus"
).show(truncate=False)


# In[5]:


(
    rooms_gold_metrics_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_rooms"
    )
)


# In[8]:


fb_silver_df = spark.read.table(
    "silver_daily_fb"
)

print("Total records:", fb_silver_df.count())

fb_silver_df.printSchema()


# In[10]:


fb_gold_metrics_df = (
    fb_silver_df
    .withColumn(
        "FBProfit",
        when(
            (col("DataQualityStatus") == "Valid") &
            col("FBRevenue").isNotNull() &
            col("FBCost").isNotNull(),
            col("FBRevenue") - col("FBCost")
        )
    )
    .withColumn(
        "FBProfitMargin",
        when(
            (col("FBRevenue") > 0) &
            col("FBProfit").isNotNull(),
            (col("FBProfit") / col("FBRevenue")) * 100
        )
    )
    .withColumn(
        "AverageSpendPerCover",
        when(
            (col("Covers") > 0) &
            (col("DataQualityStatus") == "Valid") &
            col("FBRevenue").isNotNull(),
            col("FBRevenue") / col("Covers")
        )
    )
)

display(fb_gold_metrics_df)


# In[12]:


(
    fb_gold_metrics_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_fb"
    )
)


# In[21]:


budget_silver_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Silver.dbo.silver_daily_budget"
)

budget_typed_df = (
    budget_silver_df
    .withColumn("BusinessDate", to_date("BusinessDate"))
    .withColumn("IngestionDate", to_date("IngestionDate"))
    .withColumn("SourceFileDate", to_date("SourceFileDate"))
    .withColumn("RoomBudget", col("RoomBudget").cast("double"))
    .withColumn("FBBudget", col("FBBudget").cast("double"))
)

budget_typed_df.printSchema()
display(budget_typed_df)


# In[23]:


budget_gold_metrics_df = (
    budget_typed_df
    .withColumn(
        "TotalBudget",
        F.when(
            (col("DataQualityStatus") == "Valid") &
            col("RoomBudget").isNotNull() &
            col("FBBudget").isNotNull(),
            col("RoomBudget") + col("FBBudget")
        )
    )
)

(
    budget_gold_metrics_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_budget"
    )
)


# In[33]:


sales_silver_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Silver.dbo.silver_daily_sales"
)

print("Total records:", sales_silver_df.count())

sales_silver_df.printSchema()

sales_type_df = (
    sales_silver_df
        .withColumn(
            "BusinessDate", 
            to_date("BusinessDate")
        )
)

sales_type_df.show()


# In[29]:


(
    sales_type_df
    .groupBy("Segment")
    .agg(
        count("*").alias("RecordCount"),
        sum("SalesRevenue").alias("TotalSalesRevenue")
    )
    .orderBy("Segment")
    .show(truncate=False)
)


# In[35]:


sales_gold_df = (
    sales_type_df
    .select(
        "BusinessDate",
        "HotelID",
        "Segment",
        "SalesRevenue",
        "IngestionDate",
        "SourceFileDate",
        "DataQualityStatus"
    )
)
print("Total records:", sales_gold_df.count())

sales_gold_df.show()


# In[42]:


sales_type_df = (
    sales_silver_df
    .withColumn(
        "BusinessDate",
        coalesce(
            to_date("BusinessDate", "yyyy-MM-dd"),
            to_date("BusinessDate", "dd/MM/yyyy")
        )
    )
)
sales_type_df.select(
        "BusinessDate",
        "HotelID",
        "Segment",
        "SalesRevenue",
        "IngestionDate",
        "SourceFileDate",
        "DataQualityStatus"
    )


print("Total records:", sales_type_df.count())

print(
    "Records with missing dates:",
    sales_type_df.filter(
        col("BusinessDate").isNull()
    ).count()
)

(
    sales_gold_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_sales"
    )
)


# In[43]:


expenses_silver_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Silver.dbo.silver_daily_expenses"
)

print("Total records:", expenses_silver_df.count())

expenses_silver_df.printSchema()


# In[46]:


(
    expenses_gold_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_expenses"
    )
)


# In[51]:


hotel_silver_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Silver.dbo.silver_hotel_master"
)

hotel_gold_df = (
    hotel_silver_df
    .select(
        "HotelID",
        "HotelName",
        "City",
        "Country",
        "AvailableRooms"
    )
)

print("Total hotels:", hotel_gold_df.count())

print(
    "Distinct HotelIDs:",
    hotel_gold_df.select("HotelID").distinct().count()
)

hotel_gold_df.show()

(
    hotel_gold_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_dim_hotel"
    )
)


# In[52]:


gold_tables = [
    "gold_daily_rooms",
    "gold_daily_fb",
    "gold_daily_budget",
    "gold_daily_sales",
    "gold_daily_expenses",
    "gold_dim_hotel"
]

for table_name in gold_tables:
    df = spark.read.table(
        f"GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.{table_name}"
    )

    print(f"{table_name}: {df.count()} records")


# In[53]:


gold_budget_check_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_budget"
)

display(
    gold_budget_check_df.select(
        "HotelID",
        "RoomBudget",
        "FBBudget",
        "TotalBudget",
        "DataQualityStatus"
    )
)


# In[4]:


from pyspark.sql import functions as F

sales_silver_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Silver.dbo.silver_daily_sales"
)

sales_gold_df = (
    sales_silver_df
    .withColumn(
        "BusinessDate",
        F.coalesce(
            F.to_date("BusinessDate", "yyyy-MM-dd"),
            F.to_date("BusinessDate", "dd/MM/yyyy")
        )
    )
)
display(
    sales_gold_df
    .filter(F.col("BusinessDate").isNull())
)
print("Total records:", sales_gold_df.count())

print(
    "Records with missing dates:",
    sales_gold_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)


# In[6]:


corrected_sales_df = spark.read.table(
    "GlobalStay_Hotel_Analytics.LH_Hotel_Gold.dbo.gold_daily_sales"
)

print("Total records:", corrected_sales_df.count())

print(
    "Missing dates:",
    corrected_sales_df.filter(
        F.col("BusinessDate").isNull()
    ).count()
)

display(corrected_sales_df.orderBy("HotelID", "Segment"))

