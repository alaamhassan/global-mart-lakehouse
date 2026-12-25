import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType, DateType, TimestampType, TimestampNTZType


load_dotenv()

def profile_table(spark,table_name,grain_cols,category_cols=None):

    df=spark.table(table_name)

    if not df.isEmpty():
        # 1. Print the schema
        print("1. Printing the Schema")
        df.printSchema()
        print("-----------------------------------------------------------------------")

        # 2.Get sample rows
        print("2. Get First Five Rows")
        df.show(5, truncate=False)
        print("-----------------------------------------------------------------------")

        # 3.Grain/Duplicate Check
        print("3. Grain/Duplicate Check")
        row_count=df.count()
        distinct_row_count=df.select(grain_cols).distinct().count()
        if row_count != distinct_row_count:
            print(f"Duplicates❌:There are \"{row_count-distinct_row_count}\" Duplicates!")
        else:
            print("No Duplicates✅")
        print("-----------------------------------------------------------------------")

        # 4.Null Count Per column
        print("4. Null Count Check")
        null_counts=[]
        for column in df.columns:
            null_counts.append(F.sum(F.col(column).isNull().cast("int")).alias(column))
            
        df.select(null_counts).show(vertical=True)
        print("-----------------------------------------------------------------------")

        # 5.Category Check
        print("5. Category Check")
        if category_cols is None:

            category_cols = []
            str_cols=[]
            for col,dtype in df.dtypes:
                if dtype=="string" and not col.startswith("_"):
                    str_cols.append(col)

            if str_cols: 
                cardinality_row =df.select(
                    [F.approx_count_distinct(col).alias(col) for col in str_cols]  
                ).collect()[0]

                for col in str_cols:
                    if 2 <= cardinality_row[col] <=30:
                        category_cols.append(col)
            else:
                print("No String Columns.")

        if category_cols:
                for col in category_cols:
                        df.groupBy(col).count().show() 
        else:
            print("No Suitable String Columns to Check.")

        print("-----------------------------------------------------------------------")

        #6. Date range check
        print("6. Date Range Check")

        range_check=[]
        for field in df.schema.fields:
            col=field.name
            dtype=field.dataType

            if col.startswith("_"):
                continue

            if isinstance(dtype,NumericType):          
                range_check.append(F.min(col).alias(f"min_{col}"))
                range_check.append(F.max(col).alias(f"max_{col}"))
                range_check.append((F.max(col)-F.min(col)).alias(f"range_{col}"))

            elif isinstance(dtype,(DateType,TimestampType,TimestampNTZType)):          
                range_check.append(F.min(col).alias(f"min_{col}"))
                range_check.append(F.max(col).alias(f"max_{col}"))
                range_check.append((F.datediff(F.max(col),F.min(col))).alias(f"range_{col}"))
       
        if range_check:         
            df.select(
                range_check
            ).show(vertical=True,truncate=False)
        else:
            print("No Numerical or DateType column.")
        print("-----------------------------------------------------------------------")
    
    else:
        print("Table is Empty!")




spark=SparkSession.builder \
                .appName("pyspark-silver-globalmart")\
                .master("local[*]")\
                .config("spark.jars.packages",
                        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0,"
                        "org.apache.hadoop:hadoop-aws:3.3.4,"
                        "com.amazonaws:aws-java-sdk-bundle:1.12.262"
                        )\
                .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")\
                .config("spark.sql.catalog.globalmart","org.apache.iceberg.spark.SparkCatalog")\
                .config("spark.sql.catalog.globalmart.type","hive")\
                .config("spark.sql.catalog.globalmart.uri","thrift://localhost:9083")\
                .config("spark.sql.catalog.globalmart.warehouse","s3a://globalmart-lakehouse/")\
                .config("spark.hadoop.fs.s3a.endpoint","http://localhost:9000")\
                .config("spark.hadoop.fs.s3a.access.key",os.getenv("MINIO_ROOT_USER"))\
                .config("spark.hadoop.fs.s3a.secret.key",os.getenv("MINIO_ROOT_PASSWORD"))\
                .config("spark.hadoop.fs.s3a.path.style.access","true")\
                .config("spark.hadoop.fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem")\
                .getOrCreate()        


tables = [
    ("globalmart.bronze.olist_customers", ["customer_id"]),
    ("globalmart.bronze.olist_orders", ["order_id"]),
    ("globalmart.bronze.olist_geolocation", ["geolocation_zip_code_prefix"]),
    ("globalmart.bronze.olist_order_items", ["order_id", "order_item_id"]),
    ("globalmart.bronze.olist_order_payments", ["order_id", "payment_sequential"]),
    ("globalmart.bronze.olist_order_reviews", ["review_id"]),
    ("globalmart.bronze.olist_products", ["product_id"]),
    ("globalmart.bronze.olist_sellers", ["seller_id"]),
    ("globalmart.bronze.product_category_name_translation", ["product_category_name"]),
]

for table_name, pk_cols in tables:
    print(f"\n==================== {table_name} ====================")
    profile_table(spark, table_name, pk_cols)

spark.stop()