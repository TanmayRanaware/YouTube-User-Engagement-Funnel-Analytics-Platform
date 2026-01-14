# YouTube User Engagement & Funnel Analytics Platform

A production-ready analytics platform for processing YouTube-style clickstream events using Kafka, Spark Structured Streaming, and Hive.

## Architecture Overview

```
┌─────────────┐
│   Kafka     │  Event Ingestion
│  Producer   │  ──────────────>
└─────────────┘
      │
      ▼
┌─────────────┐
│   Kafka     │  Event Streaming
│   Topics    │  (video_impressions, 
└─────────────┘   video_engagement_events,
      │            subscription_events)
      │
      ▼
┌─────────────────────────────┐
│  Spark Structured Streaming │  Real-time Processing
│  - Schema Validation        │  - Deduplication
│  - Watermarking             │  - Sessionization
│  - Metrics Computation      │
└─────────────────────────────┘
      │
      ▼
┌─────────────┐
│    Hive     │  Data Warehouse
│   Tables    │  (Parquet, Partitioned)
└─────────────┘
      │
      ▼
┌─────────────┐
│  Spark SQL  │  Batch Analytics
│  Queries    │  - Funnel Analysis
│             │  - Retention Cohorts
│             │  - Creator Metrics
└─────────────┘
```

## Project Structure

```
youtube-analytics/
├── kafka/
│   ├── producer.py          # Event producer with user journey simulation
│   └── requirements.txt
├── spark/
│   ├── streaming_job.py     # Structured streaming pipeline
│   ├── batch_analytics.sql  # Spark SQL analytics queries
│   ├── schemas.py           # Event schemas
│   ├── data_quality.py     # Data quality checks
│   └── requirements.txt
├── hive/
│   └── ddl.sql              # Hive table definitions
├── docker/
│   └── docker-compose.yml   # Infrastructure setup
├── data/                     # Sample data (optional)
└── README.md
```

## Event Types

### 1. Impression
- Triggered when video appears in user feed
- Fields: `user_id`, `video_id`, `source`, `device`, `position`

### 2. Video Click
- User clicks on video thumbnail
- Fields: `user_id`, `video_id`, `source`, `device`, `click_position`

### 3. Watch Start
- Video playback begins
- Fields: `user_id`, `video_id`, `video_length_sec`, `watch_time_sec`

### 4. Watch Progress
- User reaches milestones (10%, 25%, 50%, 75%, 90%)
- Fields: `progress_percentage`, `watch_time_sec`, `drop_off`

### 5. Watch Complete
- Video finishes playing
- Fields: `completion_percentage`, `watch_time_sec`

### 6. Engagement Events
- **Like**: User likes the video
- **Comment**: User comments on video
- **Subscribe**: User subscribes to channel

## Data Flow

### 1. Event Generation (Kafka Producer)

```bash
cd kafka
pip install -r requirements.txt
python producer.py --num-journeys 1000 --continuous
```

**Features:**
- Simulates realistic user journeys
- 60% click-through rate from impressions
- 80% watch start rate from clicks
- 50% completion rate
- Engagement events (like: 30%, comment: 10%, subscribe: 5%)

### 2. Stream Processing (Spark Structured Streaming)

```bash
cd spark
pip install -r requirements.txt
spark-submit streaming_job.py
```

**Processing Steps:**
1. **Read from Kafka**: Consume events from topics
2. **Schema Validation**: Parse JSON and validate against schemas
3. **Deduplication**: Remove duplicate events using (user_id, video_id, timestamp, event_type)
4. **Watermarking**: Handle late-arriving events (5-minute window)
5. **Sessionization**: Group events by session_id with 30-minute windows
6. **Metrics Computation**:
   - Watch time percentage
   - Drop-off points
   - Engagement rates
7. **Write to Hive**: Partitioned by `event_date` in Parquet format

### 3. Data Storage (Hive)

**Fact Tables:**
- `video_engagement_fact`: All engagement events
- `watch_progress_fact`: Watch progress milestones and drop-offs
- `subscription_fact`: Subscription events

**Dimension Tables:**
- `video_dim`: Video metadata
- `user_dim`: User attributes
- `device_dim`: Device information

**Data Quality Tables:**
- `bad_records`: Malformed events for inspection
- `data_quality_metrics`: Quality scores and statistics

### 4. Batch Analytics (Spark SQL)

**Funnel Analysis:**
```sql
-- Conversion rates from impression → click → watch → complete → subscribe
SELECT * FROM daily_funnel;
```

**Retention Cohorts:**
```sql
-- User retention by first watch date
SELECT cohort_date, day_1_retention, day_7_retention, day_30_retention
FROM user_cohorts;
```

**Creator Metrics:**
```sql
-- Top creators by engagement
SELECT creator_id, total_viewers, avg_completion_rate, total_subscriptions
FROM creator_performance;
```

## Setup Instructions

### Prerequisites

- Docker and Docker Compose
- Python 3.8+
- Java 8+ (for Spark)
- Kafka (via Docker)
- Spark 3.5+ (via Docker or local)
- Hive Metastore (via Docker)

### 1. Start Infrastructure

```bash
cd docker
docker-compose up -d
```

This starts:
- Zookeeper (port 2181)
- Kafka (port 9092)
- Spark Master (port 8080)
- Spark Worker
- PostgreSQL (port 5432)
- Hive Metastore (port 9083)

### 2. Create Kafka Topics

```bash
docker exec -it youtube-kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic video_impressions \
  --partitions 3 \
  --replication-factor 1

docker exec -it youtube-kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic video_engagement_events \
  --partitions 3 \
  --replication-factor 1

docker exec -it youtube-kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic subscription_events \
  --partitions 3 \
  --replication-factor 1
```

### 3. Create Hive Tables

```bash
# Connect to Hive
docker exec -it youtube-hive-metastore hive

# Run DDL
source /path/to/hive/ddl.sql;
```

### 4. Start Event Producer

```bash
cd kafka
pip install -r requirements.txt
python producer.py --num-journeys 1000
```

### 5. Start Streaming Job

```bash
cd spark
pip install -r requirements.txt
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  streaming_job.py
```

### 6. Run Batch Analytics

```bash
spark-sql -f spark/batch_analytics.sql
```

## Data Quality & Governance

### Schema Enforcement
- All events validated against predefined schemas
- Malformed records logged to `bad_records` table

### Deduplication
- Events deduplicated using composite key: (user_id, video_id, timestamp, event_type)
- Window-based deduplication with row_number()

### Null Checks
- Required fields validated (user_id, video_id, event_type, timestamp)
- Null statistics tracked in quality metrics

### Partition Validation
- All tables partitioned by `event_date` (YYYY-MM-DD format)
- Invalid partitions rejected

### Idempotent Writes
- Event IDs generated using MD5 hash
- Prevents duplicate writes on retries

### Quality Metrics
- Quality scores calculated per table
- Metrics stored in `data_quality_metrics` table
- Daily quality reports available

## Metrics & Analytics

### Funnel Metrics
- **CTR (Click-Through Rate)**: Clicks / Impressions
- **Watch Rate**: Watch Starts / Clicks
- **Completion Rate**: Completions / Watch Starts
- **Subscription Rate**: Subscriptions / Completions

### Engagement Metrics
- **Watch Time**: Average watch time per video
- **Completion Percentage**: Average completion rate
- **Engagement Score**: Likes × 1 + Comments × 2 + Subscriptions × 3

### Retention Metrics
- **Day 1 Retention**: Users active 1 day after first watch
- **Day 7 Retention**: Users active 7 days after first watch
- **Day 30 Retention**: Users active 30 days after first watch

### Drop-off Analysis
- Milestone-based drop-off tracking (10%, 25%, 50%, 75%, 90%)
- Average watch time at each milestone
- Drop-off percentage per milestone

## Performance Optimizations

### Spark Optimizations
- Adaptive query execution enabled
- Partition coalescing for better parallelism
- Checkpointing for fault tolerance
- Watermarking for late data handling

### Hive Optimizations
- Parquet format with Snappy compression
- Partitioning by event_date for query performance
- Transactional tables for ACID compliance

### Kafka Optimizations
- Idempotent producer enabled
- 3 partitions per topic for parallelism
- Replication factor 1 (development)

## Monitoring & Troubleshooting

### Check Kafka Topics
```bash
docker exec -it youtube-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic video_engagement_events \
  --from-beginning
```

### Check Spark UI
- Master UI: http://localhost:8080
- Streaming UI: http://localhost:4040 (when job running)

### Check Data Quality
```sql
SELECT * FROM youtube_analytics.data_quality_metrics
ORDER BY metric_date DESC;
```

### Check Bad Records
```sql
SELECT * FROM youtube_analytics.bad_records
WHERE error_date = current_date();
```

## Scaling Considerations

### Horizontal Scaling
- Add more Kafka partitions for higher throughput
- Scale Spark workers for parallel processing
- Use Kafka consumer groups for parallel consumption

### Vertical Scaling
- Increase Spark worker memory/cores
- Increase Kafka broker resources
- Optimize Hive table partitioning strategy

## Production Deployment

### Security
- Enable Kafka SSL/TLS
- Use Kerberos for Hive authentication
- Encrypt data at rest (HDFS encryption)

### Monitoring
- Integrate with Prometheus/Grafana
- Set up alerting for data quality issues
- Monitor Kafka lag and Spark processing times

### Backup & Recovery
- Regular Hive table backups
- Kafka topic replication
- Checkpoint location backups

## License

MIT License

## Author

YouTube Analytics Platform - Built for production-scale analytics

