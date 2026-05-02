# E-Commerce Data Warehouse Simulation and Spark Performance Tuning

## Project Overview
This project builds an offline data processing pipeline using PySpark. It simulates the ingestion and analysis of e-commerce user behavior logs, with a specific focus on addressing common data engineering challenges: **Data Skew** and **NULL value handling**.

## Tech Stack
* **Language:** Python
* **Engine:** Apache Spark 3.4.1 (PySpark, Spark SQL)
* **Storage:** Local File System, Parquet

## Project Pipeline

### 1. Data Generation (`Mock_data.py`)
Generates over 500,000 simulated JSON log records representing a standard user conversion funnel (PageView -> Click -> Purchase). 
* **Intentional anomalies injected:**
  * Assigned 15% of the total traffic to a single user (`User_9999`) to simulate a heavily skewed "hot key".
  * Injected NULL values into the `user_id` field (5% ratio) to simulate dirty data/frontend tracking bugs.

### 2. Data Ingestion (`data_ingestion.py`)
Acts as the Operational Data Store (ODS) layer. Reads the raw unstructured JSON logs, infers the schema, and converts the data into **Parquet** format to optimize disk I/O and enable efficient columnar querying.

### 3. Data Exploration (`data_exploration.py`)
Utilizes Spark SQL for initial data profiling:
* Identifies the skewed key (`User_9999`) via aggregation.
* Demonstrates the behavioral differences between `COUNT(1)` and `COUNT(column_name)` when handling NULL values, preventing data loss in metric calculations.

### 4. Skew Optimization (`skew_salting.py` & `skew_aqe.py`)
Simulates a Join operation between the skewed fact table and a dimension table. Resolves the single-node bottleneck (OOM risk) using two distinct approaches:
* **Approach A (Manual Salting):** Rewrote the SQL logic to append random suffixes (0-9) to the skewed key in the fact table, while broadcasting/expanding the dimension table using `explode()`. This manually distributes the heavy partition across multiple nodes.
* **Approach B (Spark AQE):** Enabled Adaptive Query Execution in Spark 3.x. Dynamically lowered the `skewedPartitionThresholdInBytes` to allow Catalyst to automatically split skewed partitions at runtime via `CustomShuffleReader`, achieving optimization without code intrusion.

## Troubleshooting Log
During local development on Windows, several environment and framework-level issues were resolved:

* **`TypeError: 'JavaPackage' object is not callable`**
  * *Cause:* Py4J incompatibility with Python 3.12+. 
  * *Fix:* Created a virtual environment (`venv`) to downgrade the Python interpreter to version 3.10.
* **`java.lang.UnsatisfiedLinkError` (Windows specific)**
  * *Cause:* Missing Hadoop native C++ libraries for Windows file system permissions. 
  * *Fix:* Downloaded and configured `winutils.exe` and `hadoop.dll`, and set the `HADOOP_HOME` environment variable.
* **`[UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS]`**
  * *Cause:* Using the `explode()` generator directly inside a `concat()` function.
  * *Fix:* Refactored the SQL query to isolate the generator function inside a subquery before performing string concatenation.
* **`java.lang.UnsupportedClassVersionError: class file version 61.0 ... up to 52.0`**
  * *Cause:* Version mismatch between the Java Runtime Environment and Pyspark. Spark versions (Java 17 / class version 61) crashed on the local Java 8 (class version 52).
  * *Fix:* Maintain Java 8 and explictly downgraded Pyspark to version `3.4.1`.
* **Environment Variable Pollution**
  * *Cause:* Global Windows environment variables (e.g. `SPARK_HOME`) intercepted the virtual environment (`.venv`).
  * *Fix:* Wrote dynamic Python code to purge `os.environ['SPARK_HOME']` at runtime, forcing Spark to strictly use the isolated `.venv` dependencies.
