"""
Transformation utilities for ETL pipelines.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import trim, col, when, regexp_replace, upper, lower, to_date, broadcast, sha2, concat_ws
from pyspark.sql.types import StringType
import logging
from src.core import Step
from functools import reduce


logger = logging.getLogger(__name__)


class Filter(Step):
    def __init__(self, condition, source_key="table", target_key=None):
        super().__init__("filter")
        self.condition = condition
        self.source_key = source_key
        self.target_key = target_key or source_key

    def execute(self, spark, dfs):
        df = dfs.get(self.source_key)
        if df is None:
            raise ValueError(f"FilterStep requires input DataFrame for key: {self.source_key}")

        result = df.filter(self.condition)
        dfs[self.target_key] = result
        return dfs

class SelectColumns(Step):
    def __init__(self, columns, source_key="table", target_key=None):
        super().__init__("select_columns")
        self.columns = columns
        self.source_key = source_key
        self.target_key = target_key or source_key

    def execute(self, spark, dfs):
        df = dfs[self.source_key]
        if df is None:
            raise ValueError(f"SelectColumns requires input DataFrame for key: {self.source_key}")
        
        dfs[self.target_key] = df.select(*self.columns)
        return dfs

class TrimColumns(Step):
    def __init__(self, source_key="table", columns=None, target_key=None):
        super().__init__("Trim_Columns")
        self.columns = columns
        self.source_key = source_key
        self.target_key = target_key or source_key

    def execute(self, spark, dfs):
        df = dfs[self.source_key]
        if df is None:
            raise ValueError(f"TrimColumns requires input DataFrame for key: {self.source_key}")
            
        if self.columns:
            dfs[self.target_key] = df.select([trim(col(c)).alias(c) for c in self.columns])
        else:
            dfs[self.target_key] = df.select([trim(col(c)).alias(c) for c in df.columns])
        return dfs


class RenameColumns(Step):
    def __init__(self, column_mapping: dict[str, str], source_key="table", target_key=None):
        super().__init__("Rename_Columns")
        self.column_mapping = column_mapping
        self.source_key = source_key
        self.target_key = target_key or source_key

    def execute(self, spark, dfs):
        df = dfs[self.source_key]
        if df is None:
            raise ValueError(f"RenameColumns requires input DataFrame for key: {self.source_key}")
        
        # Build select expressions: rename columns in mapping, keep others unchanged
        select_exprs = []
        for c in df.columns:
            if c in self.column_mapping:
                select_exprs.append(col(c).alias(self.column_mapping[c]))
            else:
                select_exprs.append(col(c))
        
        dfs[self.target_key] = df.select(*select_exprs)
        return dfs






class ValidateDateFormat(Step):
    """
    Adds a boolean column indicating if the column is a valid date for the given format.
    """
    
    def __init__(
        self,
        column: str,
        source_key: str = "table",
        date_format: str = "yyyy-MM-dd",
        valid_column: str = "is_valid_date",
        target_key: str = None
    ):
        super().__init__("validate_date_format")
        self.column = column
        self.source_key = source_key
        self.date_format = date_format
        self.valid_column = valid_column
        self.target_key = target_key or source_key

    def execute(self, spark, dfs):
        df = dfs[self.source_key]
        if df is None:
            raise ValueError(f"ValidateDateFormatStep requires input DataFrame for key: {self.source_key}")
        
        dfs[self.target_key] = df.withColumn(
            self.valid_column,
            to_date(col(self.column), self.date_format).isNotNull()
        )
        return dfs





from pyspark.sql.functions import expr

class AddColumns(Step):
    def __init__(self, columns: dict, source_key="table", target_key=None):
        """
        columns:
          {
            "new_col1": "expr",
            "new_col2": "expr"
          }
        """
        super().__init__("add_columns")
        self.columns = columns
        self.source_key = source_key
        self.target_key = target_key or source_key

    def execute(self, spark, dfs):
        df = dfs[self.source_key]
        if df is None:
            raise ValueError(f"AddColumnsStep requires input DataFrame for key: {self.source_key}")

        for col_name, expression in self.columns.items():
            df = df.withColumn(col_name, expr(expression))

        dfs[self.target_key] = df
        return dfs

class DropColumns(Step):
    def __init__(self, columns, source_key="table", target_key=None):
        super().__init__("drop_columns")
        self.source_key = source_key
        self.target_key = target_key or source_key
        # Ensure columns is a list
        if isinstance(columns, str):
            self.columns = [columns]
        else:
            self.columns = list(columns) if columns else []

    def execute(self, spark, dfs):
        df = dfs[self.source_key]
        if df is None:
            raise ValueError(f"DropColumns requires input DataFrame for key: {self.source_key}")
        
        if not self.columns:
            dfs[self.target_key] = df
            return dfs
        
        # Drop multiple columns
        dfs[self.target_key] = df.drop(*self.columns)
        return dfs

class JoinDataset(Step):
    def __init__(self, source_key="table", join_key=None, join_columns=None, target_key=None, join_type='inner'):
        super().__init__("join_dataset")
        self.source_key = source_key
        self.target_key = target_key or source_key
        self.join_key = join_key
        self.join_type = join_type
        self.subset_columns = join_columns

    def execute(self, spark, dfs):
        df_left = dfs[self.source_key]
        df_right = dfs.get(self.target_key)
        if df_left is None or df_right is None:
            raise ValueError(f"DeltaDetection requires input DataFrame for keys: {self.source_key}, {self.target_key}")
        
        join_cols = [self.join_key] if self.subset_columns is None else self.subset_columns
        
        delta_df = df_left.join(df_right, on=join_cols, how=self.join_type)
        
        dfs[self.target_key] = delta_df
        return dfs