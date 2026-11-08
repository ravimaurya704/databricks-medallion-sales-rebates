import os
from pyspark.sql import functions as F
from utils import get_spark_session as get_spark   # template helper (Spark with Delta enabled)

from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
RAW = str(ROOT / "src/data/raw")
BRONZE = str(ROOT / "src/data/bronze")
CONTROL = str(ROOT / "src/data/control/processed_files")


def ingest(spark, source):
    # Step 1: list the CSV files in the folder
    folder = f"{RAW}/{source}"
    all_files = []
    for name in os.listdir(folder):
        if name.endswith(".csv"):
            all_files.append(f"{folder}/{name}")

    # Step 2: find files not loaded before
    loaded = []
    if os.path.exists(CONTROL):
        for row in spark.read.format("delta").load(CONTROL).collect():
            loaded.append(row.file_path)

    new_files = []
    for path in all_files:
        if path not in loaded:
            new_files.append(path)

    if len(new_files) == 0:
        print(f"{source}: no new files")
        return

    # Step 3: read the raw data (all columns stay as text)
    df = spark.read.option("header", True).option("escape", '"').csv(new_files)

    # Step 4: rename columns, e.g. "Sale Amount" -> "sale_amount" (Delta does not allow spaces)
    for col in df.columns:
        df = df.withColumnRenamed(col, col.replace(" ", "_").lower())

    # Step 5: add columns showing where each row came from
    df = df.withColumn("_source_file", F.col("_metadata.file_name"))
    df = df.withColumn("_file_date", F.substring(F.split("_source_file", "_")[1], 1, 8))
    df = df.withColumn("_ingested_at", F.current_timestamp())

    # Step 6: append to the Bronze Delta table
    df.write.format("delta").mode("append").save(f"{BRONZE}/{source}")

  
    # Step 7: record the files and when they were loaded, so they are skipped next time
    log = spark.createDataFrame([(path,) for path in new_files], ["file_path"])
    log = log.withColumn("ingested_at", F.current_timestamp())
    log.write.format("delta").mode("append").save(CONTROL)

    print(f"{source}: loaded {len(new_files)} file(s)")


if __name__ == "__main__":
    spark = get_spark()
    try:
        ingest(spark, "sales")
        ingest(spark, "rebates")
    finally:
        spark.stop()