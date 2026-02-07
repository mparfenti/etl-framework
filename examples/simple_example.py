import os
import sys

# Ensure project root is on sys.path so `src` package can be imported
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from src.reader import *
from src.writer import *
from src.transformations import *
from src.core  import Pipeline
import logging
from src.utils import create_spark_session



logger = logging.getLogger(__name__)

def simple_pipeline():

    try:
        pipeline = Pipeline(
            spark=create_spark_session('test'),
            debug= True,
            steps=[
                ReadCsvStep(target_key="customers", path="D:\\raw\\alfam_invididuals.csv" , options={'header':True}),
                SelectColumns(['id','type','first_name','last_name'], source_key="customers", target_key="customers_new"),
                Filter("type = 'Individual'", source_key="customers_new", target_key="customers_filtered"),
                WriteParquet(path="D:\\raw\\output\\alfam1", source_key="customers_filtered")
            ]
        )

        pipeline.run()
    except Exception as e:
        print(f"Error: {e}")
        raise e


def complex_pipeline():


    jdbc_url =  "jdbc:sqlserver://localhost;databaseName=mdm"

    connection_properties = {
    "user": "localuser",
    "password": "localuser",
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    }


    spark = (
            SparkSession.builder
            .appName("ParquetToMSSQL_Test") 
            .master("local[*]")
            .config("spark.jars", "D:\\repo\\etl-framework\\drivers\\mssql-jdbc-8.4.1.jre8.jar")
            .config("spark.driver.extraClassPath", "D:\\repo\\etl-framework\\drivers\\mssql-jdbc-8.4.1.jre8.jar")
            .getOrCreate()
        )


    columns_ranamed = {
    'customer_id':'CUSTOMER_ID',
    'customer_name':'CUSTOMER_NAME',
    'email_address':'EMAIL_ADDRESS',
    'date_of_birth':'DATE_OF_BIRTH',
    'country_code':'COUNTRY_CODE'
    }

    try:
        pipeline = Pipeline(
            spark=spark,
            debug= True,
            steps=[
                MSSqlTable(target_key='customer', table='dbo.ps_customer'),
                TrimColumns(source_key='customer'),
                Filter('CUSTOMER_ID IS NOT NULL', source_key='customer'),
                RenameColumns(columns_ranamed, source_key='customer'),
                AddColumns({"PKEY":"concat_ws('|',customer_id,'ALFAM')"}, source_key='customer'),
                SelectColumns(['PKEY','CUSTOMER_NAME','EMAIL_ADDRESS','DATE_OF_BIRTH','COUNTRY_CODE'], source_key='customer'),
                MSSqlTable(table='dbo.ps_customer_hist', target_key='customer_hist')
            ]
        )

        pipeline.run()
    except Exception as e:
        print(f"Error: {e}")
        raise e

if __name__ == "__main__":
    complex_pipeline()