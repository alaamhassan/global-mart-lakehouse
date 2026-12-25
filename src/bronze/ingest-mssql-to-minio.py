import os
import urllib.parse
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import pyarrow as pa
from datetime import datetime, timezone
from pyiceberg.catalog import load_catalog
import pyarrow.compute as pc

load_dotenv()


#---------------------1. Setting the Table Names list---------------------
table_names_and_loadtype=[
    ("olist_customers","batch"),
    ("olist_orders","incremental"),
    ("olist_geolocation","batch"),
    ("olist_order_items","batch"),
    ("olist_order_payments","batch"),
    ("olist_order_reviews","batch"),
    ("olist_products","batch"),
    ("olist_sellers","batch"),
    ("product_category_name_translation","batch")
]

#---------------------2. Helper: Convert MSSQL Result to PyArrow & Load into Iceberg---------------------
def loading_tables_into_minio_and_hms(iceberg_catalog,mssql_table,table_name,load_type):
   
    # Convert MSSQL table to Columnar table
    mssql_table_rows=mssql_table.fetchall()
    if not mssql_table_rows:
        print(f"{table_name}: 0 new rows (skipped)")
        return
    
    
    data={}   
    i=0
    for column in mssql_table.keys():
        data[column]=[row[i] for row in mssql_table_rows]
        i=i+1
    

    arrow_table=pa.Table.from_pydict(data)

    arrow_table=arrow_table.append_column(
        "_ingested_at",
        pa.array([datetime.now(timezone.utc)]*arrow_table.num_rows,type=pa.timestamp("us",tz="UTC"))
    )       

    arrow_table=arrow_table.append_column(
        "_source_table",
        pa.array([f"{table_name}"]*arrow_table.num_rows,type=pa.string())
    )

    # Loading the data Into MinIO (Storage) & Hive Metastore (Catalog) Using Iceberg
    table=iceberg_catalog.create_table_if_not_exists(
        f"bronze.{table_name}",
        arrow_table.schema,
        properties={"write.format.default":"parquet"},
    )

    if load_type =="batch":
        table.overwrite(arrow_table)
    else:
        table.append(arrow_table)    

    #Print to check the output
    print(f"{table_name}: {arrow_table.num_rows} rows")
    print(f"{table_name}: {table.current_snapshot()}")


#---------------------3. Setting the Connection to Hive Metastore (Catalog) & MinIO (Storage)---------------------
config={
        "type":"hive",
        "uri":"thrift://localhost:9083",
        "warehouse":"s3a://globalmart-lakehouse/",
        "s3.endpoint":"http://localhost:9000",
        "s3.access-key-id":os.getenv("MINIO_ROOT_USER"),
        "s3.secret-access-key":os.getenv("MINIO_ROOT_PASSWORD"),
        "s3.region": "us-east-1" # Silences the harmless MinIO region warning
        }

iceberg_catalog =load_catalog("globalmart",**config)

#---------------------4. Creating the bronze Namespace if it doesn't exist---------------------
iceberg_catalog.create_namespace_if_not_exists("bronze")


#---------------------5. Setting the Connection to MSSQL Database---------------------
DATABASE_NAME='BrazilianECommerce'
HOST='localhost'
PORT='1433'
PWD=os.getenv("MSSQL_SA_PASSWORD") 
UID="sa"

connection_uri=f'mssql+pymssql://{UID}:{urllib.parse.quote_plus(PWD)}@{HOST}:{PORT}/{DATABASE_NAME}'

ms_engine =create_engine(connection_uri,echo=False)

#---------------------6. Main Loop: Read Each Table from MSSQL & Load into Bronze Iceberg---------------------
with ms_engine.connect() as conn:
    
    for table_name, load_type in table_names_and_loadtype:  

        query=f"SELECT * FROM dbo.{table_name}"
        params={}
            
        if (table_name =="olist_orders"):        
            if iceberg_catalog.table_exists("bronze.olist_orders"):
                orders_table=iceberg_catalog.load_table("bronze.olist_orders")
                ts_col =orders_table.scan(
                        selected_fields=("order_purchase_timestamp",)          
                ).to_arrow()["order_purchase_timestamp"]
                watermark =pc.max(ts_col).as_py() if len(ts_col) > 0 else None
            else:
                watermark =None

            if watermark is not None:
                query = f"SELECT * FROM dbo.{table_name} WHERE order_purchase_timestamp > :watermark"   
                params={"watermark":watermark}         
          
        mssql_table=conn.execute(text(query),params)  

        loading_tables_into_minio_and_hms(iceberg_catalog,mssql_table,table_name,load_type)


 




    


