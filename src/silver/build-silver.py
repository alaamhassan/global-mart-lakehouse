import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

load_dotenv()

def df_clean_silver(spark,table_name,cast=None,trim_and_lower=None,drop_duplicates=None,group_by_avg=None,window=None,join=None,filling=None,select=None):
    df=spark.table(table_name)
    
    if cast: 
        for col_name, dtype, left_pad_zero in cast:
            if left_pad_zero == "0":
                df =df.withColumn(
                    col_name,
                    F.lpad(F.col(col_name).cast("string"),5,left_pad_zero)
                )
            else:
                df=df.withColumn(
                    col_name,
                    F.col(col_name).cast(dtype)
                )
    if trim_and_lower:
        for col_name in trim_and_lower:
            df=df.withColumn(
                col_name,
                F.lower(F.trim(F.col(col_name)))
            )
    
    if drop_duplicates:
        df=df.dropDuplicates(drop_duplicates["cols"])
   
    if group_by_avg: 
        group_cols=[group_by_avg["cols"]] if isinstance(group_by_avg["cols"], str) else list(group_by_avg["cols"])
        cols_to_agg=group_by_avg["metrics"]

        agg_col_names=[col for col, _ in cols_to_agg]
        other_cols=[col for col in df.columns if col not in group_cols and col not in agg_col_names]
        
        agg_exp=[F.avg(col).alias(col_alias) for col, col_alias in cols_to_agg]
        agg_exp+=[F.first(col).alias(col) for col in other_cols ]

        df=df.groupBy(*group_cols).agg(*agg_exp)

    if window:
        group_cols=[window["cols"]] if isinstance(window["cols"], str) else list(window["cols"])
        cols_to_agg=window["metrics"]

        agg_exp=[F.col(col).desc_nulls_last() for col, col_alias in cols_to_agg]
        w= (
            Window.partitionBy(*group_cols)
                  .orderBy(*agg_exp)
        )
        df =(
            df.withColumn("helper_col",F.row_number().over(w))
              .filter(F.col("helper_col")==1)
              .drop("helper_col")  
        )

    if join:
        right_table_name=join["right_table_name"]
        join_type=join["join_type"]
        left_key, right_key=join["join_keys"]
        
        if right_table_name != table_name:
            right_table=spark.table(right_table_name)
        else:
            right_table=df
    
        overlapping_col=[
            col for col in right_table.columns
            if col in df.columns and col != right_key
        ]
        right_table=right_table.drop(*overlapping_col)

        if left_key == right_key:
            df=df.join(right_table,on=left_key,how=join_type)
        else:
            df =df.join(
                right_table,
                df[left_key]==right_table[right_key],
                how=join_type).drop(right_table[right_key])

            
    if filling: 
        for col_name, fill_value in filling.items():
            df=df.fillna({col_name: fill_value})

    if select:
        df=df.select(*select)

    return df


def write_silver(df, table_name):
    df=df.withColumn("_silver_processed_at",F.current_timestamp())

    (
        df.writeTo(f"globalmart.silver.{table_name}")
          .tableProperty("write.format.default","parquet") 
          .using("iceberg")
          .createOrReplace() 
    )
    


clean_tables_actions = {
    "globalmart.bronze.olist_customers": {
        "cast": [
            ("customer_zip_code_prefix", "string", "0"),
        ],
        "trim_and_lower":
        [
            "customer_city"
        ]
    },
    "globalmart.bronze.olist_orders": {
        "cast": [
            ("order_estimated_delivery_date", "date", None),
        ],
    },
    "globalmart.bronze.olist_geolocation": {
        "cast":[
            ("geolocation_zip_code_prefix", "string", "0"), 
        ],
        "drop_duplicates":{
            "cols":["geolocation_zip_code_prefix","geolocation_lat","geolocation_lng"]
        },
        "group_by_avg": {
            "cols": ["geolocation_zip_code_prefix"],
            "metrics": [
                ("geolocation_lat", "avg_geolocation_lat"),
                ("geolocation_lng", "avg_geolocation_lng"),
            ],
        },
    },
    "globalmart.bronze.olist_order_items": {
        "cast": [
            ("order_item_id", "int", None),
            ("freight_value", "decimal(10,2)", None),
            ("price", "decimal(10,2)", None),
        ],
    },
    "globalmart.bronze.olist_order_payments": {
        "cast": [
            ("payment_installments", "int", None),
            ("payment_sequential", "int", None),
            ("payment_value", "decimal(10,2)", None),
        ],
    },
    "globalmart.bronze.olist_order_reviews": {
        "cast": [
            ("sequential_id", "int", None),
            ("review_score", "int", None),
        ],
        "window": {
            "cols": ["review_id", "order_id"],
            "metrics": [
                ("review_answer_timestamp", "last_review_answer_timestamp"),
            ],
        },
    },
    "globalmart.bronze.olist_products": {
        "cast": [
            ("product_name_length", "int", None),
            ("product_description_length", "int", None),
            ("product_photos_qty", "int", None),
        ],
        "join":
        {
        "right_table_name":"globalmart.bronze.product_category_name_translation",
        "join_type":"left",
        "join_keys":["product_category_name","product_category_name"],

        },
        "filling": {
            "product_category_name": "unknown",
            "product_category_name_english":"unknown"
        }
    },
    "globalmart.bronze.olist_sellers": {
        "cast": [
            ("seller_zip_code_prefix", "string", "0"),
        ],
        "trim_and_lower":
        [
            "seller_city"
        ]
    },
    "globalmart.bronze.product_category_name_translation": {},
}


spark=SparkSession.builder \
                .appName("pyspark.silver-globalmart")\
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


spark.sql("CREATE NAMESPACE IF NOT EXISTS globalmart.silver;")

for table_name, actions in clean_tables_actions.items():
    print(f"\n==================== {table_name} ====================")
    df=df_clean_silver(spark,table_name,**actions)
    write_silver(df, table_name.split(".")[-1])

spark.stop()
