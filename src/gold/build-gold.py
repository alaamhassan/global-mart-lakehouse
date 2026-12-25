import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

load_dotenv()

def df_prepare_gold(spark,table_name,joins=None,add_columns=None,select=None):
    df=spark.table(table_name)
    
    if joins:
        for join in joins:
            right_table_name=join["right_table_name"]
            join_type=join["join_type"]
            left_key, right_key=join["join_keys"]
            right_table_columns=join["right_table_columns"] +[right_key]

            if right_table_name != table_name:
                right_table=spark.table(right_table_name)
            else:
                right_table=df
        
            overlapping_col=[
                col for col in right_table.columns
                if col not in right_table_columns
            ]
            right_table=right_table.drop(*overlapping_col)

            if left_key == right_key:
                df=df.join(right_table,on=left_key,how=join_type)
            else:
                df =df.join(
                    right_table,
                    df[left_key]==right_table[right_key],
                    how=join_type).drop(right_table[right_key])

            
    if add_columns: 
        for col_name, expression in add_columns:
            df=df.withColumn(col_name, F.expr(expression))

    if select:
        df=df.select(*select)

    return df


def write_gold(df, table_name):
    df=df.withColumn("_gold_processed_at",F.current_timestamp())

    (
        df.writeTo(f"globalmart.gold.{table_name}")
          .tableProperty("write.format.default","parquet") 
          .using("iceberg")
          .createOrReplace() 
    )

def create_dim_date(spark,table_name,min_col,max_col):
    bounds=spark.table(table_name).select(
        F.min(F.to_date(min_col)).alias("min_date"),
        F.max(max_col).alias("max_date"),
    ).collect()[0]

    dim_date =spark.sql(f"""
        SELECT
            explode(sequence(DATE'{bounds["min_date"]}',DATE'{bounds["max_date"]}', INTERVAL 1 DAY)) AS full_date"""
    )
    dim_date=(
        dim_date
        .withColumn("date_key", F.date_format("full_date","yyyyMMdd").cast("int"))
        .withColumn("year",F.year("full_date"))
        .withColumn("quarter",F.quarter("full_date"))
        .withColumn("month",F.month("full_date"))
        .withColumn("day_of_week",F.dayofweek("full_date"))
        .withColumn("is_weekend",F.dayofweek("full_date").isin(1,7))
    )

    write_gold(dim_date, "dim_date")


clean_tables_actions = {
    "globalmart.silver.olist_customers": {
        "gold_table_name": "dim_customers",
        "select":[
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state"
            ]
    },
    "globalmart.silver.olist_geolocation": {
        "gold_table_name": "dim_geolocation",
        "select":[
            "geolocation_zip_code_prefix",
            "geolocation_city",
            "geolocation_state",
            "avg_geolocation_lat",
            "avg_geolocation_lng"
            ]
    },
    "globalmart.silver.olist_order_items": {
        "gold_table_name": "fact_order_items",
        "joins":[
        {
        "right_table_name":"globalmart.silver.olist_orders",
        "join_type":"left",
        "join_keys":["order_id","order_id"],
        "right_table_columns":[
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ]
        },
        {
        "right_table_name":"globalmart.silver.olist_customers",
        "join_type":"left",
        "join_keys":["customer_id","customer_id"],
        "right_table_columns":[
            "customer_zip_code_prefix"
        ]
        },
                {
        "right_table_name":"globalmart.silver.olist_sellers",
        "join_type":"left",
        "join_keys":["seller_id","seller_id"],
        "right_table_columns":[
            "seller_zip_code_prefix"
        ]
        }
        ],
        "add_columns": [
            ("order_quantity","1"),
            ("total_item_value","price + freight_value"),
            ("order_date_key","cast(date_format(order_purchase_timestamp,'yyyyMMdd') as int)")
        ],
        "select":[
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "customer_id",
            "order_status",
            "order_quantity",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "shipping_limit_date",
            "customer_zip_code_prefix",
            "seller_zip_code_prefix",
            "price",
            "freight_value",
            "total_item_value",
            "order_date_key"
            ]
    },
    "globalmart.silver.olist_order_payments": {
        "gold_table_name": "fact_order_payments",
        "joins":[
        {
        "right_table_name":"globalmart.silver.olist_orders",
        "join_type":"left",
        "join_keys":["order_id","order_id"],
        "right_table_columns":[
            "customer_id",
            "order_status",
            "order_purchase_timestamp"
        ]
        },
        {
        "right_table_name":"globalmart.silver.olist_customers",
        "join_type":"left",
        "join_keys":["customer_id","customer_id"],
        "right_table_columns":[
            "customer_zip_code_prefix"
        ]
        }
        ],
        "add_columns": [
            ("order_date_key","cast(date_format(order_purchase_timestamp,'yyyyMMdd') as int)")
        ],
        "select":[
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            "customer_id",
            "order_status",
            "order_date_key",
            "order_purchase_timestamp",
            "customer_zip_code_prefix",
            ]
    },
    "globalmart.silver.olist_order_reviews": {
        "gold_table_name": "fact_order_reviews",
        "joins":[
        {
        "right_table_name":"globalmart.silver.olist_orders",
        "join_type":"left",
        "join_keys":["order_id","order_id"],
        "right_table_columns":[
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date"
        ]
        },
        {
        "right_table_name":"globalmart.silver.olist_customers",
        "join_type":"left",
        "join_keys":["customer_id","customer_id"],
        "right_table_columns":[
            "customer_zip_code_prefix"
        ]
        }
        ],
        "add_columns": [
            ("order_purchase_date_key","cast(date_format(order_purchase_timestamp,'yyyyMMdd') as int)"),
            ("review_creation_date_key","cast(date_format(review_creation_date,'yyyyMMdd') as int)"),
            ("order_delivered_date_key","cast(date_format(order_delivered_customer_date,'yyyyMMdd') as int)")
        ],
        "select":[
            "review_id",
            "order_id",
            "customer_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_purchase_date_key",
            "review_creation_date_key",
            "order_delivered_date_key",
            "customer_zip_code_prefix"
        ]
    },
    "globalmart.silver.olist_products": {
        "gold_table_name": "dim_products",
        "select":
        [
            "product_category_name",
            "product_id",
            "product_name_length",
            "product_description_length",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_category_name_english"
        ]
    },
    "globalmart.silver.olist_sellers": {
        "gold_table_name": "dim_sellers",
        "select":
        [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        ]
    }
}


spark=SparkSession.builder \
                .appName("pyspark.gold-globalmart")\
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


spark.sql("CREATE NAMESPACE IF NOT EXISTS globalmart.gold;")

print(f"\n==================== Ingesting Dim Date into gold ====================")
create_dim_date(spark,"globalmart.silver.olist_orders","order_purchase_timestamp","order_estimated_delivery_date") 

for silver_table_name, actions in clean_tables_actions.items():
    gold_table_name=actions.pop("gold_table_name")
    print(f"\n==================== Ingesting {gold_table_name} into gold====================")
    df=df_prepare_gold(spark,silver_table_name,**actions)
    write_gold(df, gold_table_name)



spark.stop()
