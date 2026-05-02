import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

# ==================== Environment Isolation ====================
if 'SPARK_HOME' in os.environ:
    del os.environ['SPARK_HOME']
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
os.environ['HADOOP_HOME'] = r'E:\hadoop'  
# ====================================================

# enable AQE, disable broadcast join
spark = SparkSession.builder \
    .appName("Skew Optimization - AQE") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Loading data")
fact_df = spark.read.parquet("ecommerce_behavior_logs.parquet").filter(col("user_id").isNotNull())
dim_df = fact_df.select("user_id").distinct().withColumn("user_level", lit("VIP"))

fact_df.createOrReplaceTempView("fact_logs")
dim_df.createOrReplaceTempView("dim_users")

print("\n" + "="*50)
print("Starting AQE Skew Join")
start_time_aqe = time.time()

# force AQE to trigger on small data
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "10240") 
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")

aqe_sql = """
    SELECT count(1) as aqe_join_result
    FROM fact_logs f
    JOIN dim_users d ON f.user_id = d.user_id
"""

aqe_df = spark.sql(aqe_sql)
aqe_df.show()

aqe_df.explain()

print(f"\nTime taken: {time.time() - start_time_aqe:.2f} seconds")
spark.stop()