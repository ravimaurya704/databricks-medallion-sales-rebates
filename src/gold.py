"""
Gold layer: star schema for reporting.
- Dimensions: dim_country, dim_sales_rep, dim_customer, dim_product, dim_date
- fx_rates: one ECB reference rate per currency (1 EUR = rate units of that currency)
- fact_sales: one row per clean sale, keys + measures only, with amounts in local currency and EURO
"""
from pyspark.sql import functions as F
from utils import get_spark_session as get_spark   # spark template (Spark with Delta enabled)

SILVER = "src/data/silver"           
GOLD = "src/data/gold"

# EURO rates of 16 Feb 2026 (middle of the sales period, 10-20 Feb 2026).
# 1 EUR = rate units of the currency, so EUR amount = local amount / rate.
FX_RATE_DATE = "2026-02-16"
FX_RATES = [("EUR", 1.0), ("USD", 1.1855), ("GBP", 0.8690), ("CAD", 1.6155), ("MXN", 20.3378)]


def read(spark, path):                          # Reading the delta table from silver layer
    return spark.read.format("delta").load(path)


def save(df, name):                             # write delta table to gold layer, overwrite if exists, overwrite schema if changed
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{GOLD}/{name}")


def iso(col):
    # The sales files use UK, the ISO code is GB (the sales rep country codes already use GB)
    return F.when(F.col(col) == "UK", "GB").otherwise(F.col(col))


def check_unique(df, key, name):                                # check the primary key logic of the dimension tables
    # A dimension key must appear once, otherwise the join to the fact would create extra rows
    print(f"{name}: {df.count()} rows, {df.select(key).distinct().count()} distinct {key}")


def build_dimensions(spark, sales):                             # Building all the dimensions tables

    #Combining customer and sale location details into a single country dimension table.
    # One country table used in two roles: where the customer is, and where the sale happened
    customer_loc = sales.select(iso("customer_country_code").alias("country_code"),
                                F.col("customer_country").alias("country"),
                                F.col("customer_region").alias("region"))
    sale_loc = sales.select(iso("sales_country_code").alias("country_code"),
                            F.col("sale_country").alias("country"),
                            F.col("sale_region").alias("region"))
    country = customer_loc.union(sale_loc).distinct()

    sales_rep = sales.select("sales_rep_id", "sales_rep_name", "sales_rep_country",
                             "sales_rep_country_code", "sales_rep_region").distinct()
    
    customer = sales.select("customer_id", "customer_name").distinct()

    product = sales.select("product_id", "product_name", "segment", "category", "sub_category").distinct()

    # Date dimension: every date used by a sale or a rebate
    dates = (sales.select(F.col("sale_datetime").alias("date"))
                  .union(sales.select(F.col("rebate_datetime").alias("date")))
                  .filter(F.col("date").isNotNull()).distinct())
    date = (dates.withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
                 .withColumn("year", F.year("date"))
                 .withColumn("month", F.month("date"))
                 .withColumn("day", F.dayofmonth("date"))
                 .withColumn("weekday", F.date_format("date", "EEEE")))

    save(country, "dim_country")
    save(sales_rep, "dim_sales_rep")
    save(customer, "dim_customer")
    save(product, "dim_product")
    save(date, "dim_date")

    check_unique(country, "country_code", "dim_country")
    check_unique(sales_rep, "sales_rep_id", "dim_sales_rep")
    check_unique(customer, "customer_id", "dim_customer")
    check_unique(product, "product_id", "dim_product")


def build_fx(spark):                                                    # Building the currency exchange rates table
    fx = (spark.createDataFrame(FX_RATES, ["currency_code", "rate_per_euro_raw"])
           .withColumn("rate_per_euro", F.col("rate_per_euro_raw").cast("decimal(18,6)"))
           .drop("rate_per_euro_raw")
           .withColumn("rate_date", F.lit(FX_RATE_DATE).cast("date"))   # Date at which Currency rates taken
           .withColumn("source", F.lit("Euro rates from Internet")))    # source mentioned in table
    save(fx, "fx_rates")
    return fx
    

def build_fact(spark, sales, fx):                                        # Building the fact table
    df = sales.join(fx.select("currency_code", "rate_per_euro"),
                    sales["currencycode"] == fx["currency_code"], how="left")

    # Convert sale and rebate to EUR: local amount / rate, then net = sale - rebate (so the columns add up)
    for col in ["sale_amount", "rebate_amount"]:
        df = df.withColumn(f"{col}_euro", F.round(F.col(col) / F.col("rate_per_euro"), 2).cast("decimal(18,2)"))
    df = df.withColumn("net_amount_euro", F.col("sale_amount_euro") - F.col("rebate_amount_euro"))

    fact = df.select(
        "sale_transaction_id",
        # dimensions
        "sales_rep_id", "customer_id", "product_id",
        iso("customer_country_code").alias("customer_country_code"),           # -> dim_country (customer location)
        iso("sales_country_code").alias("sale_country_code"),                  # -> dim_country (sale location)
        F.date_format("sale_datetime", "yyyyMMdd").cast("int").alias("sale_date_key"),
        F.date_format("rebate_datetime", "yyyyMMdd").cast("int").alias("rebate_date_key"),
        # measures
        "unit_quantity",
        F.col("currencycode").alias("currency_code"),
        "sale_amount", "rebate_amount", "net_amount",
        "sale_amount_euro", "rebate_amount_euro", "net_amount_euro",
        # flags
        "rebate_type", "has_rebate", "rebate_exceeds_sale")
    save(fact, "fact_sales")

    # Checks: the join must not add or lose rows, and every currency must have a rate
    print(f"fact_sales: {fact.count()} rows (silver sales_reconciled: {sales.count()})")
    print(f"rows without an FX rate: {df.filter(F.col('rate_per_euro').isNull()).count()}")


if __name__ == "__main__":
    spark = get_spark()
    try:
        sales = read(spark, f"{SILVER}/sales_reconciled")
        build_dimensions(spark, sales)
        fx = build_fx(spark)
        build_fact(spark, sales, fx)
    finally:
        spark.stop()