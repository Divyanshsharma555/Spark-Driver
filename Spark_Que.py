from pyspark.sql import SparkSession
from pyspark.sql.functions import *
spark = SparkSession.builder \
    .appName("Spark") \
    .getOrCreate()
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("Data/Sample - Superstore.csv")
 
# Q1: Explain the roles of the Driver, Cluster Manager, and Executor in a Spark application. 
# Apache Spark uses a Master-Worker Architecture. It has three parts:

# 1. Driver:--
# The Driver is the program. It controls the Spark application.
# Here are its main jobs:
# * It makes a SparkSession.
# * It reads what the user writes in PySpark.
# * It changes the code into a Directed Acyclic Graph or DAG for short.
# * It plans what tasks to do.
# * It sends these tasks to Workers.
# * It gets results back from Workers.
# The Driver does all this to make Spark work.
# The main parts of Spark are Driver, Workers and SparkSession.
# Spark is a tool, for data.

# spark = SparkSession.builder \
#     .appName("Spark") \
#     .getOrCreate()

# 2. Cluster Manager:--
# The Cluster Manager manages the computing resources.
# Its job is to:
# Allocate CPU cores,RAM.
# Start Executors on worker machines.

# Spark can use:--
# Standalone Cluster Manager
# YARN
# Apache Mesos
# Kubernetes

# 3. Executor:--
# Executors run on Worker Nodes.
# Their responsibilities:

# Execute tasks assigned by the Driver.
# Process partitions.
# Store cached data.
# Return results to the Driver.



# Q2: How does Spark’s Lazy Evaluation strategy improve performance when chain-processing large datasets? 

# Spark does not execute transformations immediately.Instead,it records them and waits until an Action is called.This is called Lazy Evaluation.
# Example:--
# df=spark.read.csv("Data/Sample - Superstore.csv",
#                   header=True,inferSchema=True)
# filtered=df.filter(df.Region=="West")
# selected=filtered.select("Sales","Profit")

# all this will not executes until we write
# selected.show()

# This Reduces:--
# Memory Usage.
# CPU usage.
# Disk I/O.


# Q3: Write a Spark command to read a CSV file located at "data/source.csv", ensuring the first row is treated as a header and inferSchema is enabled. 

# df = spark.read \
#      .option("header", True) \
#      .option("inferSchema", True) \
#      .csv("Data/Sample - Superstore.csv")

# Q4: What is the difference between CSV and Parquet in terms of storage (row-based vs. columnar) and why does it matter for performance? 

# | Feature            | CSV           | Parquet              |
# | ------------------ | ------------- | -------------------- |
# | Storage            | Row-based     | Column-based         |
# | File Size          | Large         | Smaller (compressed) |
# | Read Speed         | Slower        | Faster               |
# | Compression        | No            | Yes                  |
# | Predicate Pushdown | No            | Yes                  |
# | Best Use           | Data exchange | Analytics & Big Data |

# Parquet Faster:--
# Suppose yoiur dataset has 20 columns and your query only needs Sales and Profit
# - CSV reads all 20 columns.
# - Parquet reads only the required columns.
# This reduces the Disk reads,Memory usage,Processing time.

# Q5: Given a DataFrame df, write a query to select the columns product_id and price where the category is 'Electronics'. 

# df.filter(col("Category")=="Technology") \
#    .select("Product ID","Sales") \
#    .show()

# Q6: Write the code to "revise" a DataFrame by renaming the column old_name to new_name and casting the price column from a String to a Double. 

# df=df1.withColumnRenamed("Sales","Total_Sales") \
#      .withColumn("Total_Sales",col("Total_Sales").cast(DoubleType()))
# df1.printSchema()
# df1.show(10)

# Q7: How does Spark use the Lineage Graph (DAG) to provide fault tolerance if a worker node fails? 

# Spark records every transformation such as filtered(),select(),groupBy() in a Directed Acyclic Graph,also called the Lineage Graph.greatest.
# If an executor or worker node fails,Spark does not reload the entire dataset.Instead,it uses the lineage graph to recompute only the lost partition from original data and transformations.
# Example:--

# df=spark.read.csv(...)
# filtered=df.filter(col("Sales")>500)
# selected=filtered.select("Customer Name","Sales")

# Q8: Write a query to filter a DataFrame df_orders for rows where the status is 'Completed' AND the amount is greater than 1000. 

# df2 = df.filter((col("Ship Mode") == "Standard Class") & (expr("try_cast(Sales as double)") > 1000))
# df2.show()

# Q9: Explain the concept of Predicate Pushdown in Parquet and how it affects the amount of data loaded into memory. 

# Predicate Pushdown is an optimization where spark sends filter conditions directly toi the Parquet file reader.
# Instead of loading all rows into memory and then filtering them,Spark reads only rows that satisfies condition.

# Example:--
# df=spark.read.parquet("output/parquet")
# df.filter(col("Sales")>1000).show()

# Advantages:--
# - Less Disk I/O
# - Faster Execution
# - Lower memory usage

# Q10: Write a code snippet to add a new column final_price which is the base_price multiplied by 1.18 (18% tax). 

# df3=df.withColumn("Final_Sales",col("Sales")*1.18)
# df3.select("Sales","Final_Sales").show(10)

# Q11: What is the difference between Transformations and Actions? Provide two examples of each. 

# In Apache Spark,Operations are divided into Transformations and Actions

# | Transformations                          | Actions                              |
# | ---------------------------------------- | ------------------------------------ |
# | Create a new DataFrame or RDD            | Trigger execution and return results |
# | Lazy Evaluation                          | Immediate Execution                  |
# | Do not execute until an Action is called | Execute all pending transformations  |

# Example Of Transformation:-

# * filter():--
# df_fil=df.filter(col("Sales")>1000)

# *select():--
# df_sel=df.select("Customer Nmae","Sales")

# Example Of Actions:--

# * show()
# df.show(10)

# *count()
# print(df.count())

# Q12: Write the Spark command to load a Parquet file from "path/to/input", filter out any rows where user_id is null, and save the result as a CSV at "path/to/output". 

# df.write.mode("overwrite").parquest("Output/parquest_data")
# parquest_df=spark.read.parquest("Output/parquest_data")
# fill_df=parquest_df.filter(col("Customer ID").isNotNull())
# fill_df.write \
#        .mode("overwrite") \
#        .option("header",True) \
#        .csv("Output/finalop_csv")

# Q13: In Spark Architecture, what is the difference between Client Mode and Cluster Mode? 

# | Client Mode                             | Cluster Mode                                 |
# | --------------------------------------- | -------------------------------------------- |
# | Driver runs on local machine            | Driver runs inside the cluster               |
# | Used during development                 | Used in production                           |
# | Application stops if client disconnects | Continues running even if client disconnects |
# | Easier for debugging                    | Better fault tolerance                       |

# Client Mode:--

# Laptop (Driver)
#         │
#         ▼
# Executors

# Cluster Mode:--

# Laptop
#      │
# Submit Job
#      │
# Cluster
#      │
# Driver
#      │
# Executors

# Q14: Write a query to filter a dataset for rows where the region is 'North' OR the priority is 'High'. 

df4=df.filter((col("Region")=="West")|(col("Ship Mode")=="First Class"))
df4.show()

# Q15: When exploring a dataset, why is it safer to use .show(5) instead of .collect() on a multi-terabyte dataset? 
 
# .show(5) will show only first five records 
# Advantage:--
# - Fast 
# - Uses very little memory

# .collect collects every row from all executors and sends the complete dataset to Driver
# Advantage:--
# - Consumes excessive Memory
# - slow down application