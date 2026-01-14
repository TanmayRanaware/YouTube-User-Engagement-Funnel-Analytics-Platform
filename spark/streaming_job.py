"""
Spark Structured Streaming Job for YouTube Analytics
Processes Kafka events, validates, deduplicates, and writes to Hive tables
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum as spark_sum,
    avg, max as spark_max, min as spark_min, first, last,
    when, lit, current_timestamp, date_format, expr, md5,
    row_number, monotonically_increasing_id
)
from pyspark.sql.types import StringType
from pyspark.sql.window import Window
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class YouTubeStreamingProcessor:
    """Spark Structured Streaming processor for YouTube events"""
    
    def __init__(self, spark: SparkSession):
        """
        Initialize streaming processor
        
        Args:
            spark: SparkSession instance
        """
        self.spark = spark
        self.spark.conf.set("spark.sql.adaptive.enabled", "true")
        self.spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        
    def read_from_kafka(self, topic: str, starting_offsets: str = "latest") -> 'DataFrame':
        """
        Read stream from Kafka topic
        
        Args:
            topic: Kafka topic name
            starting_offsets: Starting offset (earliest/latest)
            
        Returns:
            DataFrame with Kafka data
        """
        return (
            self.spark
            .readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", "localhost:9092")
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false")
            .option("kafka.group.id", f"youtube_analytics_{topic}")
            .load()
        )
    
    def parse_json_events(self, df, schema, topic_name: str):
        """
        Parse JSON events from Kafka with schema validation
        
        Args:
            df: Input DataFrame from Kafka
            schema: Expected schema
            topic_name: Topic name for error handling
            
        Returns:
            DataFrame with parsed events
        """
        from spark.schemas import (
            IMPRESSION_SCHEMA, ENGAGEMENT_SCHEMA, SUBSCRIPTION_SCHEMA
        )
        
        # Select schema based on topic
        if topic_name == 'video_impressions':
            event_schema = IMPRESSION_SCHEMA
        elif topic_name == 'video_engagement_events':
            event_schema = ENGAGEMENT_SCHEMA
        elif topic_name == 'subscription_events':
            event_schema = SUBSCRIPTION_SCHEMA
        else:
            event_schema = schema
        
        # Parse JSON and validate schema
        parsed_df = (
            df
            .select(
                col("key").cast("string").alias("kafka_key"),
                col("value").cast("string").alias("json_value"),
                col("timestamp").alias("kafka_timestamp"),
                col("partition"),
                col("offset")
            )
            .withColumn(
                "parsed_data",
                from_json(col("json_value"), event_schema)
            )
            .filter(col("parsed_data").isNotNull())  # Drop malformed records
            .select(
                col("kafka_key"),
                col("kafka_timestamp"),
                col("partition"),
                col("offset"),
                col("parsed_data.*")
            )
        )
        
        # Add event_id for deduplication
        parsed_df = parsed_df.withColumn(
            "event_id",
            md5(
                col("user_id").cast("string") +
                col("video_id").cast("string") +
                col("timestamp").cast("string") +
                col("event_type").cast("string")
            )
        )
        
        # Convert timestamp string to timestamp type
        parsed_df = parsed_df.withColumn(
            "event_timestamp",
            to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
        )
        
        # Add partition column (event_date)
        parsed_df = parsed_df.withColumn(
            "event_date",
            date_format(col("event_timestamp"), "yyyy-MM-dd")
        )
        
        return parsed_df
    
    def deduplicate_events(self, df):
        """
        Deduplicate events using (user_id, video_id, timestamp, event_type)
        
        Args:
            df: Input DataFrame
            
        Returns:
            Deduplicated DataFrame
        """
        window_spec = Window.partitionBy(
            "user_id", "video_id", "event_timestamp", "event_type"
        ).orderBy(col("kafka_timestamp").desc())
        
        deduplicated = (
            df
            .withColumn("row_num", row_number().over(window_spec))
            .filter(col("row_num") == 1)
            .drop("row_num")
        )
        
        return deduplicated
    
    def process_impressions(self):
        """Process impression events stream"""
        logger.info("Starting impression events stream...")
        
        df = self.read_from_kafka("video_impressions")
        parsed_df = self.parse_json_events(df, None, "video_impressions")
        deduplicated_df = self.deduplicate_events(parsed_df)
        
        # Write to console for debugging (remove in production)
        query = (
            deduplicated_df
            .writeStream
            .outputMode("append")
            .format("console")
            .option("truncate", "false")
            .trigger(processingTime='10 seconds')
            .start()
        )
        
        return query
    
    def process_engagement_events(self):
        """Process engagement events stream with sessionization"""
        logger.info("Starting engagement events stream...")
        
        df = self.read_from_kafka("video_engagement_events")
        parsed_df = self.parse_json_events(df, None, "video_engagement_events")
        deduplicated_df = self.deduplicate_events(parsed_df)
        
        # Add watermarks for late-arriving events (5 minutes)
        watermarked_df = deduplicated_df.withWatermark(
            "event_timestamp", "5 minutes"
        )
        
        # Sessionize by session_id with 30-minute windows
        sessionized_df = (
            watermarked_df
            .withColumn(
                "session_window",
                window(
                    col("event_timestamp"),
                    "30 minutes"
                )
            )
            .groupBy(
                "session_id",
                "user_id",
                "video_id",
                "session_window",
                "event_date"
            )
            .agg(
                count("*").alias("events_in_session"),
                first("event_type").alias("first_event"),
                last("event_type").alias("last_event"),
                spark_max("watch_time_sec").alias("max_watch_time"),
                spark_max(col("video_length_sec")).alias("video_length"),
                spark_max("progress_percentage").alias("max_progress"),
                count(when(col("event_type") == "like", 1)).alias("likes"),
                count(when(col("event_type") == "comment", 1)).alias("comments")
            )
            .withColumn(
                "watch_percentage",
                when(col("video_length") > 0,
                     (col("max_watch_time") / col("video_length")) * 100)
                .otherwise(0)
            )
            .withColumn(
                "engagement_score",
                col("likes") * 1 + col("comments") * 2
            )
        )
        
        return sessionized_df
    
    def process_subscriptions(self):
        """Process subscription events stream"""
        logger.info("Starting subscription events stream...")
        
        df = self.read_from_kafka("subscription_events")
        parsed_df = self.parse_json_events(df, None, "subscription_events")
        deduplicated_df = self.deduplicate_events(parsed_df)
        
        return deduplicated_df
    
    def write_to_hive(self, df, table_name: str, mode: str = "append"):
        """
        Write DataFrame to Hive table with partitioning
        
        Args:
            df: DataFrame to write
            table_name: Hive table name
            mode: Write mode (append/overwrite)
        """
        return (
            df
            .writeStream
            .outputMode(mode)
            .format("parquet")
            .option("path", f"/user/hive/warehouse/youtube_analytics.db/{table_name}")
            .option("checkpointLocation", f"/tmp/checkpoint/{table_name}")
            .partitionBy("event_date")
            .trigger(processingTime='30 seconds')
        )
    
    def create_video_engagement_fact(self, engagement_df):
        """
        Create video_engagement_fact table from engagement events
        
        Args:
            engagement_df: Engagement events DataFrame
        """
        fact_df = (
            engagement_df
            .select(
                col("event_id"),
                col("user_id"),
                col("video_id"),
                col("event_type"),
                col("event_timestamp"),
                col("event_date"),
                col("source"),
                col("device"),
                col("session_id"),
                col("video_length_sec"),
                col("watch_time_sec"),
                col("progress_percentage"),
                col("completion_percentage"),
                when(col("event_type") == "like", 1)
                .when(col("event_type") == "comment", 2)
                .when(col("event_type") == "subscribe", 3)
                .otherwise(0)
                .alias("engagement_value")
            )
        )
        
        return fact_df
    
    def create_watch_progress_fact(self, engagement_df):
        """
        Create watch_progress_fact table from watch events
        
        Args:
            engagement_df: Engagement events DataFrame
        """
        progress_df = (
            engagement_df
            .filter(
                col("event_type").isin(["watch_start", "watch_progress", "watch_complete"])
            )
            .withColumn(
                "progress_id",
                md5(
                    col("user_id") +
                    col("video_id") +
                    col("session_id") +
                    col("event_timestamp").cast("string")
                )
            )
            .withColumn(
                "milestone",
                when(col("progress_percentage") < 10, "0-10%")
                .when(col("progress_percentage") < 25, "10-25%")
                .when(col("progress_percentage") < 50, "25-50%")
                .when(col("progress_percentage") < 75, "50-75%")
                .when(col("progress_percentage") < 90, "75-90%")
                .when(col("progress_percentage") < 100, "90-100%")
                .otherwise("100%")
            )
            .withColumn(
                "drop_off",
                when(
                    (col("event_type") == "watch_progress") &
                    (col("progress_percentage") < 100),
                    True
                ).otherwise(False)
            )
            .select(
                col("progress_id"),
                col("user_id"),
                col("video_id"),
                col("session_id"),
                col("event_timestamp"),
                col("event_date"),
                col("video_length_sec"),
                col("watch_time_sec"),
                col("progress_percentage"),
                col("milestone"),
                col("drop_off")
            )
        )
        
        return progress_df


def main():
    """Main entry point for streaming job"""
    spark = SparkSession.builder \
        .appName("YouTubeAnalyticsStreaming") \
        .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .enableHiveSupport() \
        .getOrCreate()
    
    processor = YouTubeStreamingProcessor(spark)
    
    # Process engagement events and write to Hive
    engagement_df = processor.process_engagement_events()
    fact_df = processor.create_video_engagement_fact(engagement_df)
    
    # Write to Hive table
    query = processor.write_to_hive(
        fact_df,
        "video_engagement_fact",
        "append"
    ).start()
    
    logger.info("Streaming job started. Waiting for termination...")
    query.awaitTermination()


if __name__ == '__main__':
    main()

