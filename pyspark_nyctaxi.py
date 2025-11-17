from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql.functions import when
from pyspark.sql.functions import row_number
import pandas as pd

# Create a Spark session
spark = SparkSession.builder \
    .appName("NYC Taxi Data Demo") \
    .getOrCreate()

# Load CSV into a DataFrame
df = spark.read.csv("./data/yellow_tripdata_2021-07.csv", header=True, inferSchema=True)

# Show the DataFrame schema
df.printSchema()

# Show first 5 rows
df.show(5)

# Select subset of columns
df.select("tpep_pickup_datetime", "passenger_count", "trip_distance").show(5)

# Filter for trips with more than 2 passengers
df.filter(df.passenger_count > 2).show(5)

# Group by passenger_count and aggregate average trip_distance
df.groupBy("passenger_count").avg("trip_distance").show()
df.groupBy("passenger_count").avg("fare_amount").show()

#
#df = df.withColumn(
#    "trip_distance",
#    when(
#        df["passenger_count"] == "8",  
#        99.9  # replace trip_distance with specified value
#    ).otherwise(df["trip_distance"])  # keep original value otherwise
#)

# print rows 1000 to 1005
# not efficient because zipWithIndex scans entire DF to assign indices
indexed = df.rdd.zipWithIndex().filter(lambda x: 1000 <= x[1] <= 1005)
selected_rows = indexed.map(lambda x: x[0]).collect()
print(f"Rows 1000 to 1005 are (zipWithIndex): {selected_rows}")

# pandas slicing (good for small data)
df_pd = df.limit(1006).toPandas()
print(f"Rows 1000 to 1005 are (pandas): {df_pd.iloc[1000:1006]}")

# use spark SQL analytic functions (most efficient for big data)
windowSpec = Window.orderBy("fare_amount")
df_indexed = df.withColumn("row_num", row_number().over(windowSpec))
df_slice = df_indexed.filter((df_indexed.row_num >= 1001) & (df_indexed.row_num <= 1006))
#print(f"Rows 1000 to 1005 are (SQL analytics): {df_slice.show()}")
#print(f"Rows 1000 to 1005 are (SQL analytics): {df_slice}")
print(f"Rows 1000 to 1005 are (SQL analytics): \n")
df_slice.show()
