# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg, round

# =========================
# 1. Load Local Data (CSV)
# =========================
file_path = "/Volumes/retailmarket/default/data/file/retail_fmcg_data_v2.csv"

df = spark.read.csv(file_path, header=True, inferSchema=True)

print("Schema:")
df.printSchema()
display(df.limit(10))


# COMMAND ----------

# 2. Data Cleaning
# =========================
df_clean = (
    df.na.drop(subset=["Invoice_ID", "Product_Category", "Product_Name", "Quantity", "Unit_Price", "Total_Amount"])
      .dropDuplicates()
)

print(f"✅ Cleaned Data Count: {df_clean.count()}")

# COMMAND ----------

# 3. Transformations
# =========================

# a) Category-level revenue
revenue_by_cat = (
    df_clean.groupBy("Product_Category")
    .agg(sum("Total_Amount").alias("TotalRevenue"))
    .orderBy(col("TotalRevenue").desc())
)
display(revenue_by_cat)

# b) Average basket size
avg_basket_size = (
    df_clean.groupBy("Invoice_ID")
    .agg(avg("Quantity").alias("AvgBasketSize"))
)
display(avg_basket_size)

# c) Top 10 Products by Sales Quantity
top_products = (
    df_clean.groupBy("Product_Name")
    .agg(sum("Quantity").alias("TotalSold"))
    .orderBy(col("TotalSold").desc())
    .limit(10)
)
display(top_products)

# d) Regional performance
regional_revenue = (
    df_clean.groupBy("Store_Region")
    .agg(sum("Total_Amount").alias("RegionalRevenue"))
    .orderBy(col("RegionalRevenue").desc())
)
display(regional_revenue)

# e) Profitability analysis (assume 30% margin)
df_profit = df_clean.withColumn("Cost", (col("Unit_Price") * col("Quantity") * 0.7))
profitability = (
    df_profit.withColumn("Profit", col("Total_Amount") - col("Cost"))
    .groupBy("Product_Category")
    .agg(sum("Profit").alias("TotalProfit"))
    .orderBy(col("TotalProfit").desc())
)
display(profitability)


# COMMAND ----------

# 4. Save Outputs as Tables
# =========================

# Create schema (like Hive DB)
spark.sql("CREATE DATABASE IF NOT EXISTS retail_db")

# Save cleaned data
df_clean.write.mode("overwrite").saveAsTable("retail_db.fmcg_sales")

# Save all transformations
revenue_by_cat.write.mode("overwrite").saveAsTable("retail_db.retail_revenue_by_category")
avg_basket_size.write.mode("overwrite").saveAsTable("retail_db.retail_avg_basket_size")
top_products.write.mode("overwrite").saveAsTable("retail_db.retail_top_products")
regional_revenue.write.mode("overwrite").saveAsTable("retail_db.retail_regional_revenue")
profitability.write.mode("overwrite").saveAsTable("retail_db.retail_profitability")

print("✅ All outputs saved in retail_db schema")

# COMMAND ----------

# 5. Validation Queries
# =========================
display(spark.sql("SELECT * FROM retail_db.retail_revenue_by_category LIMIT 20"))
display(spark.sql("SELECT * FROM retail_db.retail_avg_basket_size LIMIT 20"))
display(spark.sql("SELECT * FROM retail_db.retail_top_products LIMIT 20"))
display(spark.sql("SELECT * FROM retail_db.retail_regional_revenue LIMIT 20"))
display(spark.sql("SELECT * FROM retail_db.retail_profitability LIMIT 20"))

# COMMAND ----------

