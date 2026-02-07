from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from typing import Optional, Tuple, Dict
from src.core import Step
import logging

logger = logging.getLogger(__name__)

class ReadCsvStep(Step):
    def __init__(self, path, target_key="table", options={}):
        super().__init__("read_csv")
        self.path = path
        self.target_key = target_key
        self.options = options

    def execute(self, spark, dfs):
        df = spark.read.options(**self.options).csv(self.path)
        dfs[self.target_key] = df
        return dfs


class ReadSqlTable(Step):
    def __init__(
        self,
        jdbc_url,
        table=None,
        query=None,
        target_key="table",
        connection_properties=None
    ):
        super().__init__("Read_MSSQL")

        if not table and not query:
            raise ValueError("Either table or query must be provided")

        self.jdbc_url = jdbc_url
        self.target_key = target_key
        self.table = table
        self.query = query
        self.connection_properties = connection_properties or {}

    def execute(self, spark, dfs):
        if not self.table and not self.query:
            raise ValueError("Either table or query must be provided")
        
        reader = (
            spark.read
            .format("jdbc")
            .option("url", self.jdbc_url)
        )
    
        if self.table:
            reader = reader.option("dbtable", self.table)
        else:
            reader = reader.option("query", self.query)
        
        # Add all connection properties
        for k, v in self.connection_properties.items():
            reader = reader.option(k, v)
    
        df = reader.load()
        dfs[self.target_key] = df
        return dfs


class MSSqlTable(ReadSqlTable):
    """Pre-configured MSSQL reader with common connection properties."""
    
    def __init__(
        self,
        table=None,
        query=None,
        target_key="table",
        jdbc_url="jdbc:sqlserver://localhost:1433;database=mdm",
        connection_properties=None
    ):
        default_properties = {
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            "user": "localuser",
            "password": "localuser"
        }
        
        # Merge with any additional properties passed in
        if connection_properties:
            default_properties.update(connection_properties)
        
        super().__init__(
            jdbc_url=jdbc_url,
            target_key=target_key,
            table=table,
            query=query,
            connection_properties=default_properties
        )
