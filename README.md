# Big Data L3 GLSI: Divvy Bike Sharing (Chicago)

**Author:** [Your full name], worked alone (collection, Spark processing, storage, analysis, slides, video).

## Question

How do bicycle rental patterns change depending on the time of day, the day of the week and the station location? The problem behind it: whoever redistributes bikes between stations needs to know when and where demand is highest.

## Data

- **Source:** https://divvy-tripdata.s3.amazonaws.com/index.html (one CSV per month)
- **Part used:** 6 months of 2026: January, March, May, July, September, November
- **Size:** 3,196,635 rides, 611.1 MB of CSV, 13 columns (ride id, bike type, start/end time, start/end station name and id, coordinates, member or casual)
- **Raw data is not included in the archive.** Script 01 downloads it.

## Requirements

- Python 3.12, Java 17
- Python packages: `pip install pyspark matplotlib` (tested with Spark 4.3.0)
- **Windows only:** `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin` (Hadoop 3.3.6 files from https://github.com/cdarlint/winutils). The scripts set `HADOOP_HOME` themselves.

## How to run (in this order)

```
python -m venv venv
venv\Scripts\activate
pip install pyspark matplotlib

python src/01_collecte.py      # downloads the 6 months into data/raw/
python src/02_traitement.py    # Spark: clean and transform, writes data/processed/trips_clean
python src/03_stockage.py      # Spark: final Parquet, size comparison
python src/04_analyse.py       # Spark: answers + graphs in resultats/
```

Each step reads the output of the previous one, so the order matters. This is the manual "orchestration" (Chapter 7): the four steps are run by hand, in order.

## Pipeline

| Step    | Script             | What it does                                                                                                                         |
| ------- | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| Collect | `01_collecte.py`   | Lists the files available on the Divvy bucket, downloads and unzips the 6 chosen months into `data/raw/`                             |
| Process | `02_traitement.py` | Spark reads the CSVs, removes nulls/duplicates, computes the ride duration, removes invalid rides, adds hour, weekday, month columns |
| Store   | `03_stockage.py`   | Writes the cleaned data as Parquet partitioned by month, checks the row count, compares sizes                                        |
| Analyze | `04_analyse.py`    | DataFrame and Spark SQL queries, 4 graphs, 5 CSV tables, final result                                                                |

## Course chapters

**Chapter 1, the problem.** 3.2 million rows and 611 MB are heavy for row-by-row processing. Data quality: about 20% of rides (649,235 of 3,196,635) have no start station. After cleaning, all 607,696 of these are electric bikes (they can be left anywhere, so no station is recorded). Also, 82,337 rides (2.6%) had an invalid duration (under 1 minute or over 24 hours) and were removed. That rule is my own choice. No duplicate `ride_id` was found.

**Chapter 2, distributed processing.** Spark splits the data into **12 partitions** (one per CPU core, in local mode) and processes them in parallel. `spark.sql.shuffle.partitions` is set to 12 for the same reason. Reading the 6 CSV files gives 13 partitions.

**Chapters 4 and 5, Spark Core, SQL, formats.**

- Transformations (lazy, they only build a plan): `read.csv`, `dropna`, `dropDuplicates`, `withColumn`, `filter`, `groupBy`, `agg`, `spark.sql(...)`.
- Actions (they trigger the computation): `count()`, `show()`, `collect()`, `write.parquet()`. In `02_traitement.py`, the first one is `n_raw = df_raw.count()`.
- Spark SQL is used for the top stations (`createOrReplaceTempView` + `spark.sql`).
- **CSV vs Parquet:** 611.1 MB vs 133.0 MB, so Parquet is 4.6 times smaller. This is not a perfect comparison: the Parquet has about 82,000 fewer rows and fewer columns. Parquet is columnar and compressed.

**Chapter 6, why Parquet and not a database.** The pipeline is analytical: data is written once and then read in bulk with grouping and aggregation. There are no concurrent updates, no transactions and no lookups by key. A database server would add setup work and no benefit. Parquet files can be read directly by Spark and by other tools. CAP (consistency, availability, partition tolerance) concerns distributed databases that must keep working when the network is split. Here everything runs on one machine, so that choice does not arise. If the results had to be served live to many users, a NoSQL store would become worth considering.

**Chapter 7 (bonus), orchestration.** Manual run of the 4 scripts in the order above, no orchestration tool.

## Results (6 months of 2026, 3,114,100 rides analysed)

Monthly rides: Jan 133,745; Mar 308,513; May 635,395; Jul 845,947; Sep 751,359; Nov 439,141.

| Question                    | Answer                                                                                         |
| --------------------------- | ---------------------------------------------------------------------------------------------- |
| Busiest hour                | 17:00 (316,199 rides). Then 16:00, 18:00, 15:00, 19:00. Smaller morning peak at 08:00          |
| Busiest day                 | Saturday (479,079 rides), only slightly above Wednesday (463,661)                              |
| Most popular start stations | Navy Pier (33,258), DuSable Lake Shore Dr & Monroe St (18,116), Michigan Ave & Oak St (17,047) |

|                     | Members   | Casual    |
| ------------------- | --------- | --------- |
| Rides               | 2,015,577 | 1,098,523 |
| Average ride        | 12.0 min  | 17.9 min  |
| Median ride         | 8.6 min   | 10.9 min  |
| Weekend share       | 23.6%     | 37.2%     |
| Electric bike share | 70.0%     | 75.9%     |

Members ride mostly on weekdays and have a sharp peak at 08:00. Casual riders peak on Saturday and ride more at midday and late in the evening. Both groups peak at 17:00.

Files: `resultats/resultat_final.csv`, 4 graphs (`1_` to `4_*.png`), the tables as CSV, and `taille_csv_vs_parquet.txt`.

## Limits

- Only 6 months, with very uneven volumes (134k rides in January vs 846k in July), so the hour and day results are dominated by summer.
- The station ranking only counts rides with a known station (about 19.5% of cleaned rides have none).
- The duration filter (1 to 1440 minutes) is a choice made for this project.
