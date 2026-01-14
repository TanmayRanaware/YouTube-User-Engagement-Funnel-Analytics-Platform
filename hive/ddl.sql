-- YouTube Analytics Hive DDL
-- Creates fact and dimension tables with partitioning

-- Create database
CREATE DATABASE IF NOT EXISTS youtube_analytics
LOCATION '/user/hive/warehouse/youtube_analytics.db';

USE youtube_analytics;

-- ============================================
-- FACT TABLES
-- ============================================

-- Video Engagement Fact Table
-- Stores all engagement events (clicks, watches, likes, comments)
CREATE TABLE IF NOT EXISTS video_engagement_fact (
    event_id STRING,
    user_id STRING,
    video_id STRING,
    event_type STRING,
    event_timestamp TIMESTAMP,
    source STRING,
    device STRING,
    session_id STRING,
    video_length_sec INT,
    watch_time_sec INT,
    progress_percentage DOUBLE,
    completion_percentage DOUBLE,
    engagement_value INT
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY',
    'transactional'='true'
);

-- Watch Progress Fact Table
-- Tracks watch progress milestones and drop-off points
CREATE TABLE IF NOT EXISTS watch_progress_fact (
    progress_id STRING,
    user_id STRING,
    video_id STRING,
    session_id STRING,
    event_timestamp TIMESTAMP,
    video_length_sec INT,
    watch_time_sec INT,
    progress_percentage DOUBLE,
    milestone STRING,
    drop_off BOOLEAN
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY',
    'transactional'='true'
);

-- Subscription Fact Table
-- Tracks subscription events
CREATE TABLE IF NOT EXISTS subscription_fact (
    subscription_id STRING,
    user_id STRING,
    video_id STRING,
    creator_id STRING,
    event_timestamp TIMESTAMP,
    source STRING,
    device STRING,
    session_id STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY',
    'transactional'='true'
);

-- ============================================
-- DIMENSION TABLES
-- ============================================

-- Video Dimension Table
CREATE TABLE IF NOT EXISTS video_dim (
    video_id STRING,
    video_title STRING,
    creator_id STRING,
    category STRING,
    video_length_sec INT,
    created_date STRING,
    updated_date STRING
)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY'
);

-- User Dimension Table
CREATE TABLE IF NOT EXISTS user_dim (
    user_id STRING,
    country STRING,
    age_group STRING,
    subscription_tier STRING,
    created_date STRING,
    updated_date STRING
)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY'
);

-- Device Dimension Table
CREATE TABLE IF NOT EXISTS device_dim (
    device_id STRING,
    device_type STRING,
    os STRING,
    browser STRING,
    created_date STRING
)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY'
);

-- ============================================
-- DATA QUALITY TABLES
-- ============================================

-- Bad Records Table (for malformed events)
CREATE TABLE IF NOT EXISTS bad_records (
    record_id STRING,
    topic STRING,
    raw_data STRING,
    error_message STRING,
    error_timestamp TIMESTAMP
)
PARTITIONED BY (error_date STRING)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY'
);

-- Data Quality Metrics Table
CREATE TABLE IF NOT EXISTS data_quality_metrics (
    metric_date STRING,
    table_name STRING,
    total_records BIGINT,
    valid_records BIGINT,
    invalid_records BIGINT,
    duplicate_records BIGINT,
    null_records BIGINT,
    quality_score DOUBLE
)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compress'='SNAPPY'
);

-- ============================================
-- INDEXES AND OPTIMIZATIONS
-- ============================================

-- Create indexes for common queries (if supported)
-- Note: Hive may not support indexes in all versions

-- ============================================
-- VIEWS FOR COMMON QUERIES
-- ============================================

-- Funnel Analysis View
CREATE OR REPLACE VIEW funnel_analysis AS
SELECT 
    event_date,
    COUNT(DISTINCT CASE WHEN event_type = 'impression' THEN user_id END) AS impressions,
    COUNT(DISTINCT CASE WHEN event_type = 'video_click' THEN user_id END) AS clicks,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_start' THEN user_id END) AS watch_starts,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_complete' THEN user_id END) AS completions,
    COUNT(DISTINCT CASE WHEN event_type = 'subscribe' THEN user_id END) AS subscriptions,
    COUNT(DISTINCT CASE WHEN event_type = 'video_click' THEN user_id END) * 100.0 / 
        NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'impression' THEN user_id END), 0) AS ctr,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_start' THEN user_id END) * 100.0 / 
        NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'video_click' THEN user_id END), 0) AS watch_rate,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_complete' THEN user_id END) * 100.0 / 
        NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'watch_start' THEN user_id END), 0) AS completion_rate,
    COUNT(DISTINCT CASE WHEN event_type = 'subscribe' THEN user_id END) * 100.0 / 
        NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'watch_complete' THEN user_id END), 0) AS subscription_rate
FROM video_engagement_fact
GROUP BY event_date;

-- Video Performance View
CREATE OR REPLACE VIEW video_performance AS
SELECT 
    v.video_id,
    v.video_title,
    v.creator_id,
    v.category,
    COUNT(DISTINCT e.user_id) AS unique_viewers,
    COUNT(*) AS total_events,
    AVG(e.watch_time_sec) AS avg_watch_time,
    AVG(e.completion_percentage) AS avg_completion_rate,
    SUM(CASE WHEN e.event_type = 'like' THEN 1 ELSE 0 END) AS total_likes,
    SUM(CASE WHEN e.event_type = 'comment' THEN 1 ELSE 0 END) AS total_comments,
    SUM(CASE WHEN e.event_type = 'subscribe' THEN 1 ELSE 0 END) AS total_subscriptions
FROM video_engagement_fact e
LEFT JOIN video_dim v ON e.video_id = v.video_id
GROUP BY v.video_id, v.video_title, v.creator_id, v.category;

