from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

RAW_PATH = "s3://weather-pipeline-30/raw/*/*/*.json"
SILVER_PATH = "s3://weather-pipeline-30/silver/weather_hourly/"

raw = spark.read.json(RAW_PATH)

# pull each array out as its own top-level column, then zip them together
flat = raw.select(
    "city",
    "latitude",
    "longitude",
    "ingested_at",
    F.col("hourly.time").alias("time"),
    F.col("hourly.temperature_2m").alias("temperature_2m"),
    F.col("hourly.precipitation").alias("precipitation"),
    F.col("hourly.relative_humidity_2m").alias("relative_humidity_2m"),
    F.col("hourly.wind_speed_10m").alias("wind_speed_10m"),
)

zipped = flat.withColumn(
    "h",
    F.explode(
        F.arrays_zip(
            "time",
            "temperature_2m",
            "precipitation",
            "relative_humidity_2m",
            "wind_speed_10m",
        )
    ),
)

hourly = zipped.select(
    "city",
    "latitude",
    "longitude",
    F.to_timestamp("ingested_at").alias("ingested_at"),
    F.to_timestamp(F.col("h.time")).alias("observed_at"),
    F.col("h.temperature_2m").cast("double").alias("temperature_c"),
    F.col("h.precipitation").cast("double").alias("precipitation_mm"),
    F.col("h.relative_humidity_2m").cast("double").alias("humidity_pct"),
    F.col("h.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
)

# keep the most recently ingested row for each city and hour
w = Window.partitionBy("city", "observed_at").orderBy(F.col("ingested_at").desc())
silver = (
    hourly.withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
    .withColumn("observed_date", F.to_date("observed_at"))
)

silver.write.mode("overwrite").partitionBy("city").parquet(SILVER_PATH)
print("rows written:", silver.count())