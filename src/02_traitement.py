import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession, functions as F

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_PATH = os.path.join(PROJECT_DIR, "data", "raw", "*.csv")
OUT_PATH = os.path.join(PROJECT_DIR, "data", "processed", "trips_clean")

# dayofweek() gives 1 = Sunday ... 7 = Saturday
DAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]

spark = (
    SparkSession.builder.appName("traitement")
    .master("local[*]")
    .config("spark.driver.memory", "4g")            # lower to 2g if your PC has little RAM
    .config("spark.sql.shuffle.partitions", "12")   # 12 = number of CPU cores here
    .config("spark.sql.session.timeZone", "UTC")    # keep the hours exactly as written in the CSV
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 1. READ (inferSchema makes Spark scan the files once to guess column types)
df_raw = spark.read.csv(RAW_PATH, header=True, inferSchema=True)
n_raw = df_raw.count()  # ACTION

# 2. CLEAN: remove rows without key values, then duplicate rides
df_dedup = df_raw.dropna(subset=["ride_id", "started_at", "ended_at"]).dropDuplicates(["ride_id"])
n_dedup = df_dedup.count()  # ACTION

# 3. TRANSFORM: duration, invalid rides, new time columns
df = (
    df_dedup
    .withColumn("duration_min", (F.col("ended_at").cast("long") - F.col("started_at").cast("long")) / 60)
    .filter(F.col("duration_min").between(1, 1440))  # keep rides from 1 minute to 24 hours
    .withColumn("start_hour", F.hour("started_at"))
    .withColumn("weekday_num", F.dayofweek("started_at"))
    .withColumn("weekday_name", F.element_at(F.array(*[F.lit(d) for d in DAYS]), F.col("weekday_num")))
    .withColumn("is_weekend", F.col("weekday_num").isin(1, 7))
    .withColumn("year_month", F.date_format("started_at", "yyyy-MM"))
    .withColumn("has_start_station", F.col("start_station_name").isNotNull())
    .select(
        "ride_id", "rideable_type", "member_casual",
        "started_at", "ended_at", "duration_min",
        "year_month", "start_hour", "weekday_num", "weekday_name", "is_weekend",
        "start_station_name", "start_station_id", "has_start_station",
        "end_station_name", "start_lat", "start_lng",
    )
)
df.cache()              # keep the result in memory so next actions don't re-read the CSVs
n_clean = df.count()    # ACTION (also fills the cache)

print("\n=== ROW COUNTS ===")
print("Raw rows:                     ", n_raw)
print("After nulls/duplicates removed:", n_dedup)
print("After invalid durations removed:", n_clean)
print("Partitions:", df.rdd.getNumPartitions())

print("\n=== SAMPLE OF NEW COLUMNS ===")
df.select("started_at", "start_hour", "weekday_num", "weekday_name", "is_weekend", "duration_min").show(5, truncate=False)  # ACTION

print("=== RIDES BY MEMBER TYPE ===")
df.groupBy("member_casual").count().show()  # ACTION

print("=== RIDES BY BIKE TYPE ===")
df.groupBy("rideable_type").count().show()  # ACTION

print("=== RIDES WITH NO START STATION, BY BIKE TYPE ===")
df.filter(~F.col("has_start_station")).groupBy("rideable_type").count().show()  # ACTION

# 4. SAVE the cleaned data (Phase 5 will build on it)
df.write.mode("overwrite").parquet(OUT_PATH)  # ACTION
print("Saved to:", OUT_PATH)

spark.stop()