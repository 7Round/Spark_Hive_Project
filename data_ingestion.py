import os
import sys

# ==================== Environment Isolation ====================
if 'SPARK_HOME' in os.environ:
    del os.environ['SPARK_HOME']
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
os.environ['HADOOP_HOME'] = r'E:\hadoop'
# ====================================================


from pyspark.sql import SparkSession
import time

spark = SparkSession.builder \
    .appName("Ecommerce Data Ingestion ODS") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

input_path = "ecommerce_behavior_logs.json"
output_path = "ecommerce_behavior_logs.parquet"

print("Reading JSON data...")
start_time = time.time()

# Schema Inference
df = spark.read.json(input_path)

print("Data schema:")
df.printSchema()

print("First 5 rows of data:")
df.show(5, truncate=False)

# Convert to Parquet and save
df.write.mode("overwrite").parquet(output_path)

end_time = time.time()
print(f"Time taken: {end_time - start_time:.2f} seconds")

spark.stop()