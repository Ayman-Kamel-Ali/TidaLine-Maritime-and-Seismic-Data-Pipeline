import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, lit, current_timestamp

spark = SparkSession.builder \
    .appName("TidaLine_Archive_ODS") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

REQUIRED_ENV = (
    "SNOWFLAKE_URL",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_ROLE",
)
missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
if missing:
    raise SystemExit(
        "Missing required environment variables: " + ", ".join(missing)
    )

sfOptions = {
    "sfURL": os.environ["SNOWFLAKE_URL"],
    "sfUser": os.environ["SNOWFLAKE_USER"],
    "sfPassword": os.environ["SNOWFLAKE_PASSWORD"],
    "sfDatabase": os.environ.get("SNOWFLAKE_DATABASE", "TIDALINE_DB"),
    "sfSchema": os.environ.get("SNOWFLAKE_SCHEMA", "PUBLIC"),
    "sfWarehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "TIDALINE_WH"),
    "sfRole": os.environ["SNOWFLAKE_ROLE"],
}

print("Extracting data from Snowflake ODS...")
ods_df = spark.read \
    .format("net.snowflake.spark.snowflake") \
    .options(**sfOptions) \
    .option("dbtable", "ODS_EARTHQUAKES") \
    .load()

archive_df = ods_df.withColumn("archive_date", current_date()) \
    .withColumn("loaded_to_silver", current_timestamp())

output_path = "/data/my_data"
print(f"Archiving data to {output_path}...")

archive_df.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("hdfs:///data/my_data")
print("Archive job completed successfully!")

spark.stop()
