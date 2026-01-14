"""
Spark Schemas for YouTube Analytics Events
Defines schemas for event validation and processing
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType, BooleanType
)


# Impression event schema
IMPRESSION_SCHEMA = StructType([
    StructField("event_type", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("video_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("source", StringType(), True),
    StructField("device", StringType(), True),
    StructField("position", IntegerType(), True),
    StructField("session_id", StringType(), True)
])

# Engagement event schema (covers click, watch_start, watch_progress, watch_complete, like, comment)
ENGAGEMENT_SCHEMA = StructType([
    StructField("event_type", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("video_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("source", StringType(), True),
    StructField("device", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("video_length_sec", IntegerType(), True),
    StructField("watch_time_sec", IntegerType(), True),
    StructField("progress_percentage", DoubleType(), True),
    StructField("completion_percentage", DoubleType(), True),
    StructField("click_position", IntegerType(), True),
    StructField("comment_text", StringType(), True),
    StructField("comment_length", IntegerType(), True)
])

# Subscription event schema
SUBSCRIPTION_SCHEMA = StructType([
    StructField("event_type", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("video_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("source", StringType(), True),
    StructField("device", StringType(), True),
    StructField("session_id", StringType(), True)
])

# Curated fact table schemas
VIDEO_ENGAGEMENT_FACT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("video_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("event_date", StringType(), False),  # Partition column
    StructField("source", StringType(), True),
    StructField("device", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("video_length_sec", IntegerType(), True),
    StructField("watch_time_sec", IntegerType(), True),
    StructField("progress_percentage", DoubleType(), True),
    StructField("completion_percentage", DoubleType(), True),
    StructField("engagement_value", IntegerType(), True)  # 1 for like, 2 for comment, etc.
])

WATCH_PROGRESS_FACT_SCHEMA = StructType([
    StructField("progress_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("video_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("event_timestamp", TimestampType(), False),
    StructField("event_date", StringType(), False),  # Partition column
    StructField("video_length_sec", IntegerType(), False),
    StructField("watch_time_sec", IntegerType(), False),
    StructField("progress_percentage", DoubleType(), False),
    StructField("milestone", StringType(), True),  # 10%, 25%, 50%, 75%, 90%, 100%
    StructField("drop_off", BooleanType(), False)
])

# Dimension table schemas
VIDEO_DIM_SCHEMA = StructType([
    StructField("video_id", StringType(), False),
    StructField("video_title", StringType(), True),
    StructField("creator_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("video_length_sec", IntegerType(), True),
    StructField("created_date", StringType(), True),
    StructField("updated_date", StringType(), True)
])

USER_DIM_SCHEMA = StructType([
    StructField("user_id", StringType(), False),
    StructField("country", StringType(), True),
    StructField("age_group", StringType(), True),
    StructField("subscription_tier", StringType(), True),
    StructField("created_date", StringType(), True),
    StructField("updated_date", StringType(), True)
])

DEVICE_DIM_SCHEMA = StructType([
    StructField("device_id", StringType(), False),
    StructField("device_type", StringType(), False),
    StructField("os", StringType(), True),
    StructField("browser", StringType(), True),
    StructField("created_date", StringType(), True)
])

