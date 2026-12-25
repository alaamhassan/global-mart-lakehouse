import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType, DateType, TimestampType, TimestampNTZType

load_dotenv()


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



old_id =spark.sql("""
    SELECT
        snapshot_id
    FROM
        globalmart.gold.dim_sellers.snapshots
    ORDER BY committed_at DESC
    LIMIT 1
""").collect()[0][0]
print(f"snapshot BEFORE: {old_id}")


for city in ["cairo","giza"]:
    spark.sql(f"""
        MERGE INTO globalmart.gold.dim_sellers AS target
        USING(
              SELECT
                "test_seller_001" AS seller_id,
                "00000" AS seller_zip_code_prefix,
                '{city}' AS seller_city,
                'EG' AS seller_state,
                current_timestamp() AS _gold_processed_at
            ) AS source
        ON target.seller_id = source.seller_id
        WHEN MATCHED THEN UPDATE SET
            target.seller_city = source.seller_city,
            target._gold_processed_at=source._gold_processed_at
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"After MERGE ({city}) count:",
          spark.table("globalmart.gold.dim_sellers").count())


print("BEFORE count", spark.sql(f"SELECT COUNT(*) FROM globalmart.gold.dim_sellers VERSION AS OF {old_id}").collect()[0][0])
print("AFTER count", spark.sql(f"SELECT COUNT(*) FROM globalmart.gold.dim_sellers").collect()[0][0])
spark.sql("SELECT * FROM globalmart.gold.dim_sellers WHERE seller_id='test_seller_001'").show()


spark.sql("DELETE FROM globalmart.gold.dim_sellers WHERE seller_id = 'test_seller_001'")
spark.sql("SELECT snapshot_id, committed_at, operation FROM globalmart.gold.dim_sellers.snapshots ORDER BY committed_at").show(truncate=False)

spark.stop()