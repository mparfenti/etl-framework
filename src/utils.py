"""
Utility functions for ETL pipelines.
"""

from typing import List, Dict, Any, Optional
import logging
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def create_spark_session(
    app_name: str,
    master: Optional[str] = None,
    config: Optional[Dict[str, Any]] = None,
    jars: Optional[List[str]] = None
) -> 'SparkSession':
    """
    Create and configure SparkSession for Azure SQL.
    
    Args:
        app_name: Application name
        master: Spark master URL (default: local[*])
        config: Additional Spark configuration
        jars: List of JAR file paths (e.g., SQL Server JDBC driver)
        
    Returns:
        Configured SparkSession
    """
    from pyspark.sql import SparkSession
    
    builder = SparkSession.builder.appName(app_name)
    
    if master:
        builder = builder.master(master)
    
    if jars:
        jar_paths = ",".join(jars)
        builder = builder.config("spark.jars", jar_paths).config("spark.driver.extraClassPath", jar_paths)
    
    # Default configuration for Azure SQL
    default_config = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.legacy.timeParserPolicy": "LEGACY",
    }
    
    if config:
        default_config.update(config)
    
    for key, value in default_config.items():
        builder = builder.config(key, value)
    
    return builder.getOrCreate()



