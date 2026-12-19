import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession, functions as F

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_PATH = os.path.join(PROJECT_DIR, "data", "raw", "*.csv")

spark = SparkSession.builder.appName("inspect").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv(RAW_PATH, header=True, inferSchema=True)

df.printSchema()                                  # column names and types
df.show(5, truncate=False)                        # first 5 rows
print("Rows:", df.count())                        # action: triggers reading
print("Partitions:", df.rdd.getNumPartitions())

# How many missing values in each column?
df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).show(truncate=False)

spark.stop()