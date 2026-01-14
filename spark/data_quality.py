"""
Data Quality Checks and Validation
Implements schema enforcement, null checks, and data quality metrics
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, isnan, isnull, sum as spark_sum,
    current_timestamp, date_format, lit
)
from pyspark.sql.types import StructType
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataQualityChecker:
    """Data quality validation and metrics collection"""
    
    def __init__(self, spark: SparkSession):
        """
        Initialize data quality checker
        
        Args:
            spark: SparkSession instance
        """
        self.spark = spark
    
    def validate_schema(self, df, expected_schema: StructType) -> tuple:
        """
        Validate DataFrame schema against expected schema
        
        Args:
            df: DataFrame to validate
            expected_schema: Expected schema
            
        Returns:
            Tuple of (is_valid, missing_fields, extra_fields)
        """
        actual_fields = set(df.schema.fieldNames())
        expected_fields = set([f.name for f in expected_schema.fields])
        
        missing_fields = expected_fields - actual_fields
        extra_fields = actual_fields - expected_fields
        
        is_valid = len(missing_fields) == 0
        
        if not is_valid:
            logger.warning(f"Schema validation failed. Missing: {missing_fields}, Extra: {extra_fields}")
        
        return is_valid, missing_fields, extra_fields
    
    def check_nulls(self, df, table_name: str) -> 'DataFrame':
        """
        Check for null values in required fields
        
        Args:
            df: DataFrame to check
            table_name: Table name for reporting
            
        Returns:
            DataFrame with null statistics
        """
        null_stats = []
        
        for field in df.schema.fields:
            null_count = df.filter(col(field.name).isNull()).count()
            total_count = df.count()
            null_percentage = (null_count / total_count * 100) if total_count > 0 else 0
            
            null_stats.append({
                'table_name': table_name,
                'field_name': field.name,
                'null_count': null_count,
                'total_count': total_count,
                'null_percentage': null_percentage,
                'is_required': not field.nullable
            })
        
        return self.spark.createDataFrame(null_stats)
    
    def check_malformed_records(self, df, table_name: str) -> int:
        """
        Count malformed records (null in key fields)
        
        Args:
            df: DataFrame to check
            table_name: Table name for reporting
            
        Returns:
            Count of malformed records
        """
        # Key fields that should never be null
        key_fields = ['user_id', 'video_id', 'event_type', 'event_timestamp']
        
        malformed_count = 0
        for field in key_fields:
            if field in df.columns:
                count = df.filter(col(field).isNull()).count()
                malformed_count += count
                if count > 0:
                    logger.warning(f"{table_name}: {count} records with null {field}")
        
        return malformed_count
    
    def check_duplicates(self, df, key_fields: list, table_name: str) -> int:
        """
        Check for duplicate records based on key fields
        
        Args:
            df: DataFrame to check
            key_fields: List of fields that should be unique
            table_name: Table name for reporting
            
        Returns:
            Count of duplicate records
        """
        total_count = df.count()
        distinct_count = df.select(key_fields).distinct().count()
        duplicate_count = total_count - distinct_count
        
        if duplicate_count > 0:
            logger.warning(f"{table_name}: {duplicate_count} duplicate records found")
        
        return duplicate_count
    
    def validate_partitions(self, df, partition_column: str, table_name: str) -> bool:
        """
        Validate partition column exists and has valid values
        
        Args:
            df: DataFrame to check
            partition_column: Name of partition column
            table_name: Table name for reporting
            
        Returns:
            True if valid, False otherwise
        """
        if partition_column not in df.columns:
            logger.error(f"{table_name}: Partition column '{partition_column}' not found")
            return False
        
        # Check for null partitions
        null_partitions = df.filter(col(partition_column).isNull()).count()
        if null_partitions > 0:
            logger.warning(f"{table_name}: {null_partitions} records with null partition")
            return False
        
        # Check partition format (should be YYYY-MM-DD)
        invalid_format = df.filter(
            ~col(partition_column).rlike(r'^\d{4}-\d{2}-\d{2}$')
        ).count()
        
        if invalid_format > 0:
            logger.warning(f"{table_name}: {invalid_format} records with invalid partition format")
            return False
        
        return True
    
    def calculate_quality_score(self, df, table_name: str, key_fields: list) -> dict:
        """
        Calculate overall data quality score
        
        Args:
            df: DataFrame to evaluate
            table_name: Table name
            key_fields: Key fields for duplicate checking
            
        Returns:
            Dictionary with quality metrics
        """
        total_records = df.count()
        
        if total_records == 0:
            return {
                'table_name': table_name,
                'total_records': 0,
                'valid_records': 0,
                'invalid_records': 0,
                'duplicate_records': 0,
                'null_records': 0,
                'quality_score': 0.0
            }
        
        # Check nulls in key fields
        null_records = 0
        for field in key_fields:
            if field in df.columns:
                null_records += df.filter(col(field).isNull()).count()
        
        # Check duplicates
        duplicate_records = self.check_duplicates(df, key_fields, table_name)
        
        invalid_records = null_records + duplicate_records
        valid_records = total_records - invalid_records
        
        quality_score = (valid_records / total_records * 100) if total_records > 0 else 0
        
        return {
            'table_name': table_name,
            'total_records': total_records,
            'valid_records': valid_records,
            'invalid_records': invalid_records,
            'duplicate_records': duplicate_records,
            'null_records': null_records,
            'quality_score': quality_score
        }
    
    def save_quality_metrics(self, metrics: dict, event_date: str):
        """
        Save quality metrics to Hive table
        
        Args:
            metrics: Quality metrics dictionary
            event_date: Event date for partitioning
        """
        metrics_df = self.spark.createDataFrame([metrics])
        
        try:
            metrics_df.write \
                .mode("append") \
                .format("parquet") \
                .option("path", "/user/hive/warehouse/youtube_analytics.db/data_quality_metrics") \
                .saveAsTable("youtube_analytics.data_quality_metrics")
            
            logger.info(f"Quality metrics saved for {metrics['table_name']}")
        except Exception as e:
            logger.error(f"Failed to save quality metrics: {e}")
    
    def save_bad_records(self, bad_df, topic: str, error_message: str):
        """
        Save bad records to Hive table for inspection
        
        Args:
            bad_df: DataFrame with bad records
            topic: Kafka topic name
            error_message: Error description
        """
        from pyspark.sql.functions import md5, current_timestamp, date_format
        
        bad_records_df = bad_df.withColumn(
            "record_id",
            md5(col("value").cast("string"))
        ).withColumn(
            "topic",
            lit(topic)
        ).withColumn(
            "raw_data",
            col("value").cast("string")
        ).withColumn(
            "error_message",
            lit(error_message)
        ).withColumn(
            "error_timestamp",
            current_timestamp()
        ).withColumn(
            "error_date",
            date_format(current_timestamp(), "yyyy-MM-dd")
        ).select(
            "record_id", "topic", "raw_data", "error_message", "error_timestamp", "error_date"
        )
        
        try:
            bad_records_df.write \
                .mode("append") \
                .format("parquet") \
                .partitionBy("error_date") \
                .option("path", "/user/hive/warehouse/youtube_analytics.db/bad_records") \
                .saveAsTable("youtube_analytics.bad_records")
            
            logger.info(f"Saved {bad_records_df.count()} bad records from {topic}")
        except Exception as e:
            logger.error(f"Failed to save bad records: {e}")
    
    def run_quality_checks(self, df, table_name: str, key_fields: list, 
                          expected_schema: StructType = None, partition_column: str = None):
        """
        Run all quality checks on a DataFrame
        
        Args:
            df: DataFrame to check
            table_name: Table name
            key_fields: Key fields for validation
            expected_schema: Expected schema (optional)
            partition_column: Partition column name (optional)
        """
        logger.info(f"Running quality checks for {table_name}...")
        
        # Schema validation
        if expected_schema:
            is_valid, missing, extra = self.validate_schema(df, expected_schema)
            if not is_valid:
                logger.error(f"Schema validation failed for {table_name}")
        
        # Null checks
        null_stats = self.check_nulls(df, table_name)
        null_stats.show(truncate=False)
        
        # Malformed records
        malformed = self.check_malformed_records(df, table_name)
        
        # Duplicate checks
        duplicates = self.check_duplicates(df, key_fields, table_name)
        
        # Partition validation
        if partition_column:
            is_valid_partition = self.validate_partitions(df, partition_column, table_name)
            if not is_valid_partition:
                logger.error(f"Partition validation failed for {table_name}")
        
        # Calculate quality score
        metrics = self.calculate_quality_score(df, table_name, key_fields)
        logger.info(f"Quality metrics for {table_name}: {metrics}")
        
        return metrics


def main():
    """Example usage of data quality checker"""
    spark = SparkSession.builder \
        .appName("YouTubeAnalyticsDataQuality") \
        .enableHiveSupport() \
        .getOrCreate()
    
    checker = DataQualityChecker(spark)
    
    # Example: Check video_engagement_fact table
    try:
        df = spark.table("youtube_analytics.video_engagement_fact")
        metrics = checker.run_quality_checks(
            df,
            "video_engagement_fact",
            ["event_id", "user_id", "video_id", "event_type"],
            partition_column="event_date"
        )
        
        # Save metrics
        from datetime import datetime
        event_date = datetime.now().strftime("%Y-%m-%d")
        checker.save_quality_metrics(metrics, event_date)
        
    except Exception as e:
        logger.error(f"Error running quality checks: {e}")
    
    spark.stop()


if __name__ == '__main__':
    main()

