from pyspark.sql import functions as F
from utils import get_spark_session as get_spark   # template helper (Spark with Delta enabled)

BRONZE = "src/data/bronze"
SILVER = "src/data/silver"


def read(spark, path):
    return spark.read.format("delta").load(path)


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{SILVER}/{name}")


def build_sales(spark):
    df = read(spark, f"{BRONZE}/sales")

    # 1. Correct data types (decimal(18,2) also rounds to 2 decimals)
    df = (df.withColumn("unit_quantity", F.col("unit_quantity").cast("int"))
            .withColumn("sale_amount", F.col("sale_amount").cast("decimal(18,2)"))
            .withColumn("sale_datetime", F.col("sale_datetime").cast("date")))

    # 2. Split the pipe-separated columns (the pipe is written as [|] in Spark's split)
    details = F.split("product_details", "[|]")
    df = (df.withColumn("segment", F.translate(details[0], '"', ""))   # also removes the stray quote
            .withColumn("category", details[1])
            .withColumn("sub_category", details[2])
            .withColumn("product_name", details[3])
            .withColumn("product_id", F.split("product_code", "[|]")[3])
            .withColumn("sale_region", F.split("sale_location", "[|]")[0])
            .withColumn("sale_country", F.split("sale_location", "[|]")[1]))

    # 3. Amount outliers: IQR rule on the log of the amount, k = 3
    df = df.withColumn("log_amount", F.log10("sale_amount"))
    q1, q3 = df.approxQuantile("log_amount", [0.25, 0.75], 0.0)
    lower, upper = q1 - 3 * (q3 - q1), q3 + 3 * (q3 - q1)

    # 4. Reason for every failing row
    df = df.withColumn("reject_reason",
                       F.when(F.col("unit_quantity") <= 0, "bad_quantity")
                        .when((F.col("log_amount") > upper) | (F.col("log_amount") < lower), "amount_outlier"))
    df = df.drop("log_amount")

    # 5. Clean and quarantine tables
    Drop_Columns = ["product_details", "product_code", "sale_location"]
    clean = df.filter(F.col("reject_reason").isNull()).drop("reject_reason", *Drop_Columns)
    quarantine = df.filter(F.col("reject_reason").isNotNull())
    save(clean, "sales_clean")
    save(quarantine, "sales_quarantine")
    print(f"sales: {clean.count()} clean, {quarantine.count()} quarantined")


def build_rebates(spark):
    df = read(spark, f"{BRONZE}/rebates")

    # 1. Correct data types
    df = (df.withColumn("rebate_amount", F.col("rebate_amount").cast("decimal(18,2)"))
            .withColumn("rebate_datetime", F.col("rebate_datetime").cast("date")))

    # 2. Look up each sale: its amount if the sale is clean, or a flag if it was quarantined
    sales_ok = read(spark, f"{SILVER}/sales_clean").select("sale_transaction_id", "sale_amount")
    sales_bad = (read(spark, f"{SILVER}/sales_quarantine")
                 .select("sale_transaction_id").withColumn("sale_quarantined", F.lit(True)))
    df = df.join(sales_ok, on="sale_transaction_id", how="left")
    df = df.join(sales_bad, on="sale_transaction_id", how="left")

    # 3. Reason for every failing row
    df = df.withColumn("reject_reason",
                       F.when(F.col("sale_quarantined"), "parent_sale_quarantined")
                        .when(F.col("sale_amount").isNull(), "no_matching_sale"))

    # 4. Flag (but keep) rebates larger than the sale they belong to
    df = df.withColumn("rebate_exceeds_sale", F.col("rebate_amount") > F.col("sale_amount"))

    # 5. Keep only rebate columns (the sales table already holds rep, customer and location)
    keep = ["sale_transaction_id", "rebate_transaction_id", "rebate_type", "rebate_amount",
            "rebate_datetime", "rebate_exceeds_sale", "_source_file", "_file_date", "_ingested_at"]
    clean = df.filter(F.col("reject_reason").isNull()).select(keep)
    quarantine = df.filter(F.col("reject_reason").isNotNull()).select(keep + ["reject_reason"])
    save(clean, "rebates_clean")
    save(quarantine, "rebates_quarantine")
    print(f"rebates: {clean.count()} clean, {quarantine.count()} quarantined")


def build_reconciled(spark):
    sales = read(spark, f"{SILVER}/sales_clean")
    rebates = read(spark, f"{SILVER}/rebates_clean").select(
        "sale_transaction_id", "rebate_transaction_id", "rebate_type",
        "rebate_amount", "rebate_datetime", "rebate_exceeds_sale")

    # Left join keeps every clean sale, including the ~90% without a rebate
    df = sales.join(rebates, on="sale_transaction_id", how="left")
    df = df.withColumn("has_rebate", F.col("rebate_transaction_id").isNotNull())

    # No rebate means 0, so net amount works for every row (in the sale's own currency)
    df = df.withColumn("rebate_amount", F.coalesce("rebate_amount", F.lit(0).cast("decimal(18,2)")))
    df = df.withColumn("net_amount", F.col("sale_amount") - F.col("rebate_amount"))
    df = df.drop("_source_file", "_file_date", "_ingested_at")
    save(df, "sales_reconciled")

    # Check: the join must not add or lose sales rows
    print(f"reconciled: {df.count()} rows (clean sales: {sales.count()}), "
          f"{df.filter('has_rebate').count()} with a rebate")

if __name__ == "__main__":
    spark = get_spark()
    try:
        build_sales(spark)
        build_rebates(spark)
        build_reconciled(spark)
    finally:
        spark.stop()      # frees memory and port 4040