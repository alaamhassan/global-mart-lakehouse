import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType, DateType, TimestampType, TimestampNTZType

load_dotenv()


def profile_table(spark, table_name, grain_cols, category_cols=None):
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
    .appName("pyspark-silver-globalmart")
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
print("\n==================== DQ Tests ====================")
# 1. Valid price & freight ranges in olist_order_items
bad_prices = (
    spark.table("globalmart.silver.olist_order_items")
    .filter((F.col("price") < 0) | (F.col("freight_value") < 0))
    .count()
)
assert bad_prices == 0, f"FAIL: {bad_prices} negative price/freight rows!"
print("PASS: olist_order_items price & freight >= 0")

# 2. Valid review score (1..5) in olist_order_reviews
bad_scores = (
    spark.table("globalmart.silver.olist_order_reviews")
    .filter(~F.col("review_score").between(1, 5))
    .count()
)
assert bad_scores == 0, f"FAIL: {bad_scores} invalid review_score rows!"
print("PASS: olist_order_reviews score in 1..5")

# 3. No NULL category labels in olist_products
null_cats = (
    spark.table("globalmart.silver.olist_products")
    .filter(
        F.col("product_category_name").isNull()
        | F.col("product_category_name_english").isNull()
    )
    .count()
)
assert null_cats == 0, f"FAIL: {null_cats} NULL category rows!"
print("PASS: olist_products category columns have 0 NULLs")

# 4. zip_code_prefix length == 5
bad_zip = (
    spark.table("globalmart.silver.olist_customers")
    .filter(F.length("customer_zip_code_prefix") != 5)
    .count()
    + spark.table("globalmart.silver.olist_geolocation")
    .filter(F.length("geolocation_zip_code_prefix") != 5)
    .count()
    + spark.table("globalmart.silver.olist_sellers")
    .filter(F.length("seller_zip_code_prefix") != 5)
    .count()
)
assert bad_zip == 0, f"FAIL: {bad_zip} zip_code_prefix rows with length != 5!"
print("PASS: zip_code_prefix columns length = 5")

# 5. City standardization check
bad_city_standard = (
    spark.table("globalmart.silver.olist_customers")
    .filter(F.col("customer_city") != F.lower(F.trim(F.col("customer_city"))))
    .count()
    + spark.table("globalmart.silver.olist_sellers")
    .filter(F.col("seller_city") != F.lower(F.trim(F.col("seller_city"))))
    .count()
)
assert bad_city_standard == 0, f"FAIL: {bad_city_standard} city rows aren't standardized!"
print("PASS: cities columns are standardized")

# 6. olist_orders row count preserved
olist_orders_count = spark.table("globalmart.silver.olist_orders").count()
assert olist_orders_count == 99441, f"FAIL: expected 99441 orders, got {olist_orders_count}!"
print("PASS: olist_orders table is preserved")

# 7. No duplicates on geolocation_zip_code_prefix
geo_df = spark.table("globalmart.silver.olist_geolocation")
assert (
    geo_df.select("geolocation_zip_code_prefix").distinct().count() == geo_df.count()
), "FAIL: olist_geolocation has duplicate zip prefixes!"
print("PASS: olist_geolocation granularity is done")

# 8. olist_order_reviews row count preserved
reviews_df = spark.table("globalmart.silver.olist_order_reviews")
reviews_count = reviews_df.count()
assert reviews_count == 99224, f"FAIL: expected 99224 reviews, got {reviews_count}!"
print("PASS: olist_order_reviews table is preserved")

# 9. No duplicates on (review_id, order_id)
assert (
    reviews_df.select("review_id", "order_id").distinct().count() == reviews_count
), "FAIL: olist_order_reviews has duplicate (review_id, order_id) pairs!"
print("PASS: olist_order_reviews granularity is done")


#--------------------------------------Profiling Section--------------------------------------
tables = [
    ("globalmart.silver.olist_customers", ["customer_id"]),
    ("globalmart.silver.olist_orders", ["order_id"]),
    ("globalmart.silver.olist_geolocation", ["geolocation_zip_code_prefix"]),
    ("globalmart.silver.olist_order_items", ["order_id", "order_item_id"]),
    ("globalmart.silver.olist_order_payments", ["order_id", "payment_sequential"]),
    ("globalmart.silver.olist_order_reviews", ["review_id", "order_id"]),
    ("globalmart.silver.olist_products", ["product_id"]),
    ("globalmart.silver.olist_sellers", ["seller_id"]),
    ("globalmart.silver.product_category_name_translation", ["product_category_name"]),
]

print("\n==================== Begin Profiling ====================")
for table_name, pk_cols in tables:
    print(f"\n==================== {table_name} ====================")
    profile_table(spark, table_name, pk_cols)

spark.stop()

