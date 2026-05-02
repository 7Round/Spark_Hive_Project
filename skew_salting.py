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

# shut down the broadcast join to force shuffle
spark = SparkSession.builder \
    .appName("Skew Optimization - Salting") \
    .master("local[*]") \
    .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Loading data")
fact_df = spark.read.parquet("ecommerce_behavior_logs.parquet").filter(col("user_id").isNotNull())
dim_df = fact_df.select("user_id").distinct().withColumn("user_level", lit("VIP"))

fact_df.createOrReplaceTempView("fact_logs")
dim_df.createOrReplaceTempView("dim_users")

print("\n" + "="*50)
print("Starting Salting Join")
start_time_salt = time.time()

salt_sql = """
    WITH salted_fact AS (
        SELECT 
            *,
            CASE WHEN user_id = 'User_9999' THEN concat(user_id, '_', cast(floor(rand() * 10) as int))
                ELSE user_id END as salted_user_id
        FROM fact_logs
    ),
    expanded_dim AS (
        SELECT user_id, user_level, user_id as salted_user_id FROM dim_users WHERE user_id != 'User_9999'
        UNION ALL
        SELECT user_id, user_level, concat(user_id, '_', salt_suffix) as salted_user_id
        FROM (
            SELECT user_id, user_level, explode(sequence(0, 9)) as salt_suffix
            FROM dim_users 
            WHERE user_id = 'User_9999'
        )
    )
    SELECT count(1) as salted_join_result
    FROM salted_fact f
    JOIN expanded_dim d ON f.salted_user_id = d.salted_user_id
"""
spark.sql(salt_sql).show()

print(f"Time taken: {time.time() - start_time_salt:.2f} seconds")
spark.stop()