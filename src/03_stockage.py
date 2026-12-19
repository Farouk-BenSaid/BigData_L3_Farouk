import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(PROJECT_DIR, "data", "raw")
IN_PATH = os.path.join(PROJECT_DIR, "data", "processed", "trips_clean")    # written by 02
OUT_PATH = os.path.join(PROJECT_DIR, "data", "processed", "trips_parquet")  # final storage
RESULTS_DIR = os.path.join(PROJECT_DIR, "resultats")


def folder_size_mb(path, extension):
    """Total size in MB of all files with this extension inside a folder."""
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            if name.endswith(extension):
                total += os.path.getsize(os.path.join(root, name))
    return total / (1024 * 1024)


spark = (
    SparkSession.builder.appName("stockage")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "12")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 1. READ the cleaned data (lazy: nothing is read yet)
df = spark.read.parquet(IN_PATH)
n_in = df.count()  # ACTION

# 2. WRITE the final Parquet, one folder per month (partitionBy).
# repartition("year_month") sends each month to one task, so we get one file per month.
df.repartition("year_month").write.mode("overwrite").partitionBy("year_month").parquet(OUT_PATH)  # ACTION

# 3. CHECK by reading the stored data back
df_out = spark.read.parquet(OUT_PATH)
n_out = df_out.count()  # ACTION
print("\n=== CHECK ===")
print("Rows before writing:", n_in)
print("Rows read back:     ", n_out)
print("Same number of rows:", n_in == n_out)
print("Partitions when reading back:", df_out.rdd.getNumPartitions())

print("\n=== RIDES PER MONTH ===")
df_out.groupBy("year_month").count().orderBy("year_month").show()  # ACTION

# 4. COMPARE SIZES
csv_mb = folder_size_mb(RAW_DIR, ".csv")
parquet_mb = folder_size_mb(OUT_PATH, ".parquet")
lines = [
    f"Original CSV files (6 months, all rows): {csv_mb:.1f} MB",
    f"Parquet (cleaned data, partitioned):     {parquet_mb:.1f} MB",
    f"Parquet is {csv_mb / parquet_mb:.1f} times smaller ({(1 - parquet_mb / csv_mb) * 100:.0f}% saved)",
]
print("\n=== SIZE COMPARISON ===")
print("\n".join(lines))

os.makedirs(RESULTS_DIR, exist_ok=True)
with open(os.path.join(RESULTS_DIR, "taille_csv_vs_parquet.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")

spark.stop()