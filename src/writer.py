from pyspark.sql import DataFrame
from typing import Dict
from src.core import Step
from pyspark.sql.functions import lit
import logging

logger = logging.getLogger(__name__)


class WriteParquet(Step):
    def __init__(self, path, source_key="table"):
        super().__init__("write_parquet")
        self.path = path
        self.source_key = source_key

    def execute(self, spark, dfs):
        df = dfs.get(self.source_key)
        if df is None:
            raise ValueError(f"WriteParquet requires input DataFrame for key: {self.source_key}")
        (
            df.write
            .mode("overwrite")
            .parquet(self.path)
        )
        return dfs

class WriteSqlTable(Step):
    def __init__(self, table, jdbc_url, connection_properties, source_key="table", mode='append'):
        super().__init__("write_sql_table")
        self.table = table
        self.jdbc_url = jdbc_url
        self.connection_properties = connection_properties or {}
        self.source_key = source_key
        self.mode = mode

    def execute(self, spark, dfs):
        df = dfs.get(self.source_key)
        if df is None:
            raise ValueError(f"WriteSqlTable requires input DataFrame for key: {self.source_key}")
        writer = (
            df.write
            .format("jdbc")
            .mode(self.mode)
            .option("url", self.jdbc_url)
            .option("dbtable", self.table)
        )
        
        # Add all connection properties
        for k, v in self.connection_properties.items():
            writer = writer.option(k, v)
        
        writer.save()
        return dfs
