import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType, DateType, TimestampType, TimestampNTZType

load_dotenv()


def profile_table_for_gold(spark, table_name, grain_cols, category_cols=None):
    df = spark.table(table_name)

    if not df.isEmpty():
        print("1. Printing the Schema")
        df.printSchema()
        print("-----------------------------------------------------------------------")

        print("2. Get First Five Rows")
        df.show(5, truncate=False)
        print("-----------------------------------------------------------------------")

        print("3. Grain/Duplicate Check")
        row_count = df.count()
        distinct_row_count = df.select(grain_cols).distinct().count()
        if row_count != distinct_row_count:
            print(f'Duplicates❌: There are "{row_count - distinct_row_count}" Duplicates!')
        else:
            print("No Duplicates✅")
        print("-----------------------------------------------------------------------")

        print("4. Null Count Check")
        null_counts = [
            F.sum(F.col(column).isNull().cast("int")).alias(column)
            for column in df.columns
        ]
        df.select(null_counts).show(vertical=True)
        print("-----------------------------------------------------------------------")

        print("5. Category Check")
        if category_cols is None:
            category_cols = []
            str_cols = [
                col for col, dtype in df.dtypes
                if dtype == "string" and not col.startswith("_")
            ]

            if str_cols:
                cardinality_row = df.select(
                    [F.approx_count_distinct(col).alias(col) for col in str_cols]
                ).collect()[0]

                for col in str_cols:
                    if 2 <= cardinality_row[col] <= 30:
                        category_cols.append(col)
            else:
                print("No String Columns.")

        if category_cols:
            for col in category_cols:
                df.groupBy(col).count().show()
        else:
            print("No Suitable String Columns to Check.")

        print("-----------------------------------------------------------------------")

        print("6. Date Range Check")
        range_check = []
        for field in df.schema.fields:
            col = field.name
            dtype = field.dataType

            if col.startswith("_"):
                continue

            if isinstance(dtype, NumericType):
                range_check.append(F.min(col).alias(f"min_{col}"))
                range_check.append(F.max(col).alias(f"max_{col}"))
                range_check.append((F.max(col) - F.min(col)).alias(f"range_{col}"))
            elif isinstance(dtype, (DateType, TimestampType, TimestampNTZType)):
                range_check.append(F.min(col).alias(f"min_{col}"))
                range_check.append(F.max(col).alias(f"max_{col}"))
                range_check.append(F.datediff(F.max(col), F.min(col)).alias(f"range_{col}"))

        if range_check:
            df.select(range_check).show(vertical=True, truncate=False)
        else:
            print("No Numerical or DateType column.")
        print("-----------------------------------------------------------------------")
    else:
        print("Table is Empty!")


spark = (
    SparkSession.builder
    .appName("pyspark-gold-globalmart")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0,"
        "org.apache.hadoop:hadoop-aws:3.3.4,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    )
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.globalmart", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.globalmart.type", "hive")
    .config("spark.sql.catalog.globalmart.uri", "thrift://localhost:9083")
    .config("spark.sql.catalog.globalmart.warehouse", "s3a://globalmart-lakehouse/")
    .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

#--------------------------------------DQ Tests Section--------------------------------------
print("\n==================== DQ tests Section ====================")
# 1. check that join didn't change the table size
assert(
    spark.table("globalmart.silver.olist_order_items").count() == spark.table("globalmart.gold.fact_order_items").count()
), "FAIL: order_items table gold size isn't the same as the silver!"
print("PASS: order_items table size is the same.")

assert(
    spark.table("globalmart.silver.olist_order_payments").count() == spark.table("globalmart.gold.fact_order_payments").count()
), "FAIL: order_payments table gold size isn't the same as the silver!"
print("PASS: order_payments table size is the same.")

assert(
    spark.table("globalmart.silver.olist_order_reviews").count() == spark.table("globalmart.gold.fact_order_reviews").count()
), "FAIL: olist_order_reviews table gold size isn't the same as the silver!"
print("PASS: olist_order_reviews table size is the same.")

#2. check that join on the olist_order_items didn't change the calculations
assert(
    spark.table("globalmart.silver.olist_order_items").agg(F.sum("price")).collect()[0][0] == spark.table("globalmart.gold.fact_order_items").agg(F.sum("price")).collect()[0][0]
), "FAIL: order_items.price is not the same gold and silver!"
print("PASS: order_items.price is the same gold and silver.")

assert(
    spark.table("globalmart.silver.olist_order_items").agg(F.sum("freight_value")).collect()[0][0]== spark.table("globalmart.gold.fact_order_items").agg(F.sum("freight_value")).collect()[0][0]
), "FAIL: order_items.freight_value is not the same gold and silver!"
print("PASS: order_items.freight_value is the same gold and silver.")


# 3. No duplicates on any of the fact tables, or dim_date
df = spark.table("globalmart.gold.fact_order_items")
assert (
    df.select("order_id", "order_item_id").distinct().count() == df.count()
), "FAIL: olist_geolocation has duplicate zip prefixes!"
print("PASS: olist_geolocation granularity is done")

df = spark.table("globalmart.gold.fact_order_payments")
assert (
    df.select("order_id", "payment_sequential").distinct().count() == df.count()
), "FAIL: fact_order_payments has duplicate order_id, payment_sequential!"
print("PASS: fact_order_payments granularity is done")

df = spark.table("globalmart.gold.fact_order_reviews")
assert (
    df.select("review_id", "order_id").distinct().count() == df.count()
), "FAIL: fact_order_reviews has review_id ,order_id!"
print("PASS: fact_order_reviews granularity is done")

df = spark.table("globalmart.gold.dim_date")
assert (
    df.select("date_key").distinct().count() == df.count()
), "FAIL: dim_date has duplicate date_key!"
print("PASS: dim_date granularity is done")


#--------------------------------------SQL Quires Section--------------------------------------
# 4. SQL Quries
print("\n==================== SQL Quires Section ====================")
#--- Top categories products
print("Top categories products")
spark.sql("""
    SELECT
          product_category_name_english as Top_products_categories,
          SUM(total_item_value) as total_value,
          SUM(order_quantity) as total_quantity
    FROM
          globalmart.gold.fact_order_items as f LEFT JOIN  globalmart.gold.dim_products as p
          ON f.product_id = p.product_id
    GROUP BY product_category_name_english
    ORDER BY total_value DESC
    LIMIT 10      
""").show()
#--- Revenue share and average installements by payment type
print("Revenue share and average installements by payment type")
spark.sql("""
    SELECT
          payment_type,
          SUM(payment_value) as Revenue_share,
          AVG(payment_installments) as Avg_installements
    FROM
          globalmart.gold.fact_order_payments
    GROUP BY payment_type
    ORDER BY Revenue_share DESC
    LIMIT 10      
""").show()
#--- average review score by city,state
print("average review score by city,state")
spark.sql("""
    SELECT
          geolocation_state AS state,
          geolocation_city AS city,
          AVG(review_score) as AVG_review_score
    FROM
          globalmart.gold.fact_order_reviews as r LEFT JOIN globalmart.gold.dim_geolocation as g
          on r.customer_zip_code_prefix= g.geolocation_zip_code_prefix
    GROUP BY geolocation_state,geolocation_city
    HAVING COUNT (*) >=50 
    ORDER BY AVG_review_score DESC    
    LIMIT 30      
""").show()
#--- average review score by month
print("average review score by month")
spark.sql("""
    SELECT
          month AS review_creation_date,
          AVG(review_score) as AVG_review_score
    FROM
          globalmart.gold.fact_order_reviews as r LEFT JOIN globalmart.gold.dim_date as d
          on r.review_creation_date_key= d.date_key
    GROUP BY month
    HAVING COUNT (*) >=50  
    ORDER BY AVG_review_score DESC
    LIMIT 30      
""").show()


#--------------------------------------Profiling Section--------------------------------------
tables = [
    ("globalmart.gold.dim_customers", ["customer_id"]),
    ("globalmart.gold.dim_geolocation", ["geolocation_zip_code_prefix"]),
    ("globalmart.gold.fact_order_items", ["order_id", "order_item_id"]),
    ("globalmart.gold.fact_order_payments", ["order_id", "payment_sequential"]),
    ("globalmart.gold.fact_order_reviews", ["review_id", "order_id"]),
    ("globalmart.gold.dim_products", ["product_id"]),
    ("globalmart.gold.dim_sellers", ["seller_id"]),
    ("globalmart.gold.dim_date", ["date_key"]),
]

print("\n==================== Profiling Section====================")
for table_name, pk_cols in tables:
    print(f"\n==================== {table_name} ====================")
    profile_table_for_gold(spark, table_name, pk_cols)

spark.stop()