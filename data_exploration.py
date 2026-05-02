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
    .appName("Ecommerce Data Exploration") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
parquet_path = "ecommerce_behavior_logs.parquet"

# Read Parquet file
df = spark.read.parquet(parquet_path)

df.createOrReplaceTempView("ods_logs")

# Finding hotpoint users
print("\nFinding hotpoint users...")
start_time = time.time()

skew_sql = """
    SELECT user_id, COUNT(1) as action_count
    FROM ods_logs
    GROUP BY user_id
    ORDER BY action_count DESC
    LIMIT 10
    """
skew_df = spark.sql(skew_sql)
skew_df.show(truncate=False)

end_time = time.time()
print(f"Time taken for finding hotpoint users: {end_time - start_time:.2f} seconds")

# Finding dirty data
print("\nFinding dirty data...")
start_time = time.time()
null_user_sql = """
    SELECT COUNT(1) as null_user_count,
    COUNT(user_id) as total_user_count,
    SUM(CASE WHEN user_id IS NULL THEN 1 ELSE 0 END) as null_user_count
    FROM ods_logs
"""
null_user_df = spark.sql(null_user_sql)
null_user_df.show(truncate=False)

end_time = time.time()
print(f"Time taken for finding dirty data: {end_time - start_time:.2f} seconds")

spark.stop()