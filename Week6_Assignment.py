# Databricks notebook source
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Week6_Assignment").getOrCreate()

print("Spark is running successfully!")

# COMMAND ----------

spark.version

# COMMAND ----------

data = [
    (1, "Kartik", 5000),
    (2, "Rahul", 7000),
    (3, "Aman", 4500),
    (4, "Neha", 8000),
    (5, None, None)
]

columns = ["ID", "Name", "Salary"]

df = spark.createDataFrame(data, columns)

df.show()

# COMMAND ----------

df = spark.read.csv(
    "/Volumes/workspace/default/spark_volume/Sample - Superstore.csv",
    header=True,
    inferSchema=True
)

df.show(5)

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.select(
    "Order ID",
    "Customer Name",
    "Category",
    "Sales",
    "Profit"
).show(10)

# COMMAND ----------

from pyspark.sql.functions import col

df.filter(col("Sales") > 500).show(10)

# COMMAND ----------

from pyspark.sql.functions import col

df = df.withColumn("Sales", col("Sales").cast("double"))

df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

df = df.withColumn("Quantity", col("Quantity").cast("int")) \
       .withColumn("Discount", col("Discount").cast("double"))

df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

df.filter(col("Sales") > 500).show(10)

# COMMAND ----------

df.columns

# COMMAND ----------

df_new = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("quote", "\"") \
    .option("escape", "\"") \
    .csv("/Volumes/workspace/default/spark_volume/Sample - Superstore.csv")

# COMMAND ----------

df_new.select("Sales", "Product Name").show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import col

df_new.filter(col("Sales") > 500).show(10, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import sum

df_new.groupBy("Category") \
      .agg(sum("Sales").alias("Total_Sales")) \
      .show()

# COMMAND ----------

from pyspark.sql.functions import col

df_new.orderBy(col("Sales").desc()).show(10, truncate=False)

# COMMAND ----------

df_new.na.drop().show(5)