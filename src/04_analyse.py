import os
import sys
import csv

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

import matplotlib
matplotlib.use("Agg")  # save the graphs to files, no pop-up windows
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IN_PATH = os.path.join(PROJECT_DIR, "data", "processed", "trips_parquet")
RESULTS_DIR = os.path.join(PROJECT_DIR, "resultats")
os.makedirs(RESULTS_DIR, exist_ok=True)

# The 6 months we downloaded (the few rides from neighbouring months are ignored)
MAIN_MONTHS = ["2026-01", "2026-03", "2026-05", "2026-07", "2026-09", "2026-11"]
# weekday_num: 1 = Sunday ... 7 = Saturday. We show Monday first.
DAY_ORDER = [2, 3, 4, 5, 6, 7, 1]
DAY_NAMES = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}


def save_csv(filename, header, rows):
    with open(os.path.join(RESULTS_DIR, filename), "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def save_graph(filename):
    plt.tight_layout()
    plt.savefig(os.path.join(RESULTS_DIR, filename), dpi=150)
    plt.close()


spark = (
    SparkSession.builder.appName("analyse")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "12")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(IN_PATH).filter(F.col("year_month").isin(MAIN_MONTHS))
df.cache()
n_rides = df.count()  # ACTION: reads the Parquet and fills the cache
print("\nRides analysed (6 months):", f"{n_rides:,}")
df.createOrReplaceTempView("trips")  # lets us write SQL on the DataFrame

# ---------- Q1: busiest hours ----------
rows = df.groupBy("start_hour").count().collect()  # ACTION
by_hour = {r["start_hour"]: r["count"] for r in rows}
hours = list(range(24))
hour_counts = [by_hour.get(h, 0) for h in hours]
save_csv("rides_par_heure.csv", ["hour", "rides"], list(zip(hours, hour_counts)))

busiest_hour = max(hours, key=lambda h: by_hour.get(h, 0))
print("\n=== Q1: BUSIEST HOURS (top 5) ===")
for h in sorted(hours, key=lambda h: by_hour.get(h, 0), reverse=True)[:5]:
    print(f"  {h:02d}:00  {by_hour[h]:,} rides")

plt.figure(figsize=(10, 5))
plt.bar(hours, hour_counts, color="steelblue")
plt.xticks(hours)
plt.xlabel("Hour of the day (start of the ride)")
plt.ylabel("Number of rides")
plt.title("Divvy rides by hour of the day (6 months of 2026)")
save_graph("1_rides_par_heure.png")

# ---------- Q4a: hourly profile, members vs casual ----------
rows = df.groupBy("start_hour", "member_casual").count().collect()  # ACTION
hour_type = {(r["start_hour"], r["member_casual"]): r["count"] for r in rows}
plt.figure(figsize=(10, 5))
peak_by_type = {}
for rider in ["member", "casual"]:
    counts = [hour_type.get((h, rider), 0) for h in hours]
    total = sum(counts)
    peak_by_type[rider] = max(hours, key=lambda h: hour_type.get((h, rider), 0))
    plt.plot(hours, [c / total * 100 for c in counts], marker="o", label=rider)
plt.xticks(hours)
plt.xlabel("Hour of the day")
plt.ylabel("% of that rider type's rides")
plt.title("Hourly profile: members vs casual riders")
plt.legend()
save_graph("2_heure_membres_vs_occasionnels.png")

# ---------- Q2: busiest days of the week ----------
rows = df.groupBy("weekday_num", "member_casual").count().collect()  # ACTION
day_type = {(r["weekday_num"], r["member_casual"]): r["count"] for r in rows}
day_total = {d: day_type.get((d, "member"), 0) + day_type.get((d, "casual"), 0) for d in DAY_ORDER}
save_csv("rides_par_jour.csv", ["weekday", "member", "casual", "total"],
         [(DAY_NAMES[d], day_type.get((d, "member"), 0), day_type.get((d, "casual"), 0), day_total[d]) for d in DAY_ORDER])

busiest_day = max(DAY_ORDER, key=lambda d: day_total[d])
print("\n=== Q2: RIDES BY DAY OF THE WEEK ===")
for d in DAY_ORDER:
    print(f"  {DAY_NAMES[d]:<10} {day_total[d]:,}")

x = range(len(DAY_ORDER))
width = 0.4
plt.figure(figsize=(10, 5))
plt.bar([i - width / 2 for i in x], [day_type.get((d, "member"), 0) for d in DAY_ORDER], width, label="member", color="steelblue")
plt.bar([i + width / 2 for i in x], [day_type.get((d, "casual"), 0) for d in DAY_ORDER], width, label="casual", color="orange")
plt.xticks(list(x), [DAY_NAMES[d] for d in DAY_ORDER])
plt.ylabel("Number of rides")
plt.title("Divvy rides by day of the week")
plt.legend()
save_graph("3_rides_par_jour.png")

# ---------- Q3: most popular start stations (Spark SQL) ----------
top = spark.sql("""
    SELECT start_station_name, COUNT(*) AS rides
    FROM trips
    WHERE has_start_station = true
    GROUP BY start_station_name
    ORDER BY rides DESC
    LIMIT 10
""").collect()  # ACTION
save_csv("top10_stations.csv", ["start_station_name", "rides"], [(r[0], r[1]) for r in top])
print("\n=== Q3: TOP 10 START STATIONS (rides that have a station) ===")
for r in top:
    print(f"  {r['start_station_name']:<45} {r['rides']:,}")

names = [r["start_station_name"] for r in top][::-1]
values = [r["rides"] for r in top][::-1]
plt.figure(figsize=(10, 6))
plt.barh(names, values, color="seagreen")
plt.xlabel("Number of rides starting at the station")
plt.title("Top 10 start stations (rides with a known station only)")
save_graph("4_top10_stations.png")

# ---------- Q4b: members vs casual, summary table ----------
rows = df.groupBy("member_casual").agg(
    F.count("*").alias("rides"),
    F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
    F.round(F.expr("percentile_approx(duration_min, 0.5)"), 1).alias("median_duration_min"),
    F.round(F.avg(F.col("is_weekend").cast("int")) * 100, 1).alias("weekend_pct"),
    F.round(F.avg((F.col("rideable_type") == "electric_bike").cast("int")) * 100, 1).alias("electric_pct"),
).collect()  # ACTION
summary = {r["member_casual"]: r for r in rows}
save_csv("membres_vs_occasionnels.csv",
         ["rider_type", "rides", "avg_duration_min", "median_duration_min", "weekend_pct", "electric_pct"],
         [(r["member_casual"], r["rides"], r["avg_duration_min"], r["median_duration_min"], r["weekend_pct"], r["electric_pct"]) for r in rows])
print("\n=== Q4: MEMBERS VS CASUAL RIDERS ===")
print(f"{'type':<8}{'rides':>12}{'avg min':>10}{'median min':>12}{'weekend %':>11}{'electric %':>12}")
for r in rows:
    print(f"{r['member_casual']:<8}{r['rides']:>12,}{r['avg_duration_min']:>10}{r['median_duration_min']:>12}{r['weekend_pct']:>11}{r['electric_pct']:>12}")

# ---------- Final result: one short answer per question ----------
final = [
    ("Busiest hour (all riders)", f"{busiest_hour:02d}:00 ({by_hour[busiest_hour]:,} rides)"),
    ("Busiest day of the week", f"{DAY_NAMES[busiest_day]} ({day_total[busiest_day]:,} rides)"),
    ("Most popular start station", f"{top[0]['start_station_name']} ({top[0]['rides']:,} rides)"),
    ("Members: busiest hour", f"{peak_by_type['member']:02d}:00"),
    ("Casual riders: busiest hour", f"{peak_by_type['casual']:02d}:00"),
    ("Median ride length: member vs casual (min)", f"{summary['member']['median_duration_min']} vs {summary['casual']['median_duration_min']}"),
]
save_csv("resultat_final.csv", ["question", "answer"], final)
print("\n=== FINAL RESULT (resultats/resultat_final.csv) ===")
for q, a in final:
    print(f"  {q}: {a}")

print("\nFiles saved in:", RESULTS_DIR)
spark.stop()