-- YouTube Analytics - Batch Analytics Queries
-- Spark SQL queries for funnel analysis, retention, and engagement metrics

-- ============================================
-- FUNNEL ANALYSIS
-- ============================================

-- Daily Funnel Analysis
-- Tracks user journey from impression to subscription
CREATE OR REPLACE TEMPORARY VIEW daily_funnel AS
SELECT 
    event_date,
    COUNT(DISTINCT CASE WHEN event_type = 'impression' THEN user_id END) AS impressions,
    COUNT(DISTINCT CASE WHEN event_type = 'video_click' THEN user_id END) AS clicks,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_start' THEN user_id END) AS watch_starts,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_progress' THEN user_id END) AS watch_progress,
    COUNT(DISTINCT CASE WHEN event_type = 'watch_complete' THEN user_id END) AS completions,
    COUNT(DISTINCT CASE WHEN event_type = 'like' THEN user_id END) AS likes,
    COUNT(DISTINCT CASE WHEN event_type = 'comment' THEN user_id END) AS comments,
    COUNT(DISTINCT CASE WHEN event_type = 'subscribe' THEN user_id END) AS subscriptions
FROM video_engagement_fact
WHERE event_date >= date_sub(current_date(), 30)
GROUP BY event_date
ORDER BY event_date DESC;

-- Funnel Conversion Rates
SELECT 
    event_date,
    impressions,
    clicks,
    watch_starts,
    completions,
    subscriptions,
    ROUND(clicks * 100.0 / NULLIF(impressions, 0), 2) AS ctr_percentage,
    ROUND(watch_starts * 100.0 / NULLIF(clicks, 0), 2) AS click_to_watch_percentage,
    ROUND(completions * 100.0 / NULLIF(watch_starts, 0), 2) AS completion_percentage,
    ROUND(subscriptions * 100.0 / NULLIF(completions, 0), 2) AS subscription_percentage,
    ROUND(subscriptions * 100.0 / NULLIF(impressions, 0), 4) AS overall_conversion_percentage
FROM daily_funnel;

-- ============================================
-- RETENTION COHORTS
-- ============================================

-- User Retention by Cohort (First Watch Date)
CREATE OR REPLACE TEMPORARY VIEW user_cohorts AS
SELECT 
    user_id,
    MIN(event_date) AS cohort_date,
    MIN(event_timestamp) AS first_watch_timestamp
FROM video_engagement_fact
WHERE event_type = 'watch_start'
GROUP BY user_id;

-- Retention Analysis
SELECT 
    uc.cohort_date,
    COUNT(DISTINCT uc.user_id) AS cohort_size,
    COUNT(DISTINCT CASE WHEN e.event_date = uc.cohort_date THEN e.user_id END) AS day_0_users,
    COUNT(DISTINCT CASE WHEN e.event_date = date_add(uc.cohort_date, 1) THEN e.user_id END) AS day_1_users,
    COUNT(DISTINCT CASE WHEN e.event_date = date_add(uc.cohort_date, 7) THEN e.user_id END) AS day_7_users,
    COUNT(DISTINCT CASE WHEN e.event_date = date_add(uc.cohort_date, 30) THEN e.user_id END) AS day_30_users,
    ROUND(COUNT(DISTINCT CASE WHEN e.event_date = date_add(uc.cohort_date, 1) THEN e.user_id END) * 100.0 / 
          NULLIF(COUNT(DISTINCT uc.user_id), 0), 2) AS day_1_retention,
    ROUND(COUNT(DISTINCT CASE WHEN e.event_date = date_add(uc.cohort_date, 7) THEN e.user_id END) * 100.0 / 
          NULLIF(COUNT(DISTINCT uc.user_id), 0), 2) AS day_7_retention,
    ROUND(COUNT(DISTINCT CASE WHEN e.event_date = date_add(uc.cohort_date, 30) THEN e.user_id END) * 100.0 / 
          NULLIF(COUNT(DISTINCT uc.user_id), 0), 2) AS day_30_retention
FROM user_cohorts uc
LEFT JOIN video_engagement_fact e ON uc.user_id = e.user_id
WHERE uc.cohort_date >= date_sub(current_date(), 90)
GROUP BY uc.cohort_date
ORDER BY uc.cohort_date DESC;

-- ============================================
-- CREATOR ENGAGEMENT METRICS
-- ============================================

-- Creator Performance Metrics
SELECT 
    v.creator_id,
    COUNT(DISTINCT v.video_id) AS total_videos,
    COUNT(DISTINCT e.user_id) AS total_viewers,
    SUM(CASE WHEN e.event_type = 'watch_complete' THEN 1 ELSE 0 END) AS total_completions,
    AVG(e.completion_percentage) AS avg_completion_rate,
    SUM(CASE WHEN e.event_type = 'like' THEN 1 ELSE 0 END) AS total_likes,
    SUM(CASE WHEN e.event_type = 'comment' THEN 1 ELSE 0 END) AS total_comments,
    SUM(CASE WHEN e.event_type = 'subscribe' THEN 1 ELSE 0 END) AS total_subscriptions,
    AVG(e.watch_time_sec) AS avg_watch_time,
    SUM(e.watch_time_sec) AS total_watch_time_seconds
FROM video_engagement_fact e
JOIN video_dim v ON e.video_id = v.video_id
WHERE e.event_date >= date_sub(current_date(), 30)
GROUP BY v.creator_id
ORDER BY total_viewers DESC
LIMIT 100;

-- ============================================
-- DROP-OFF ANALYSIS
-- ============================================

-- Watch Drop-off Points
SELECT 
    milestone,
    COUNT(*) AS total_events,
    SUM(CASE WHEN drop_off = true THEN 1 ELSE 0 END) AS drop_offs,
    ROUND(SUM(CASE WHEN drop_off = true THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS drop_off_percentage,
    AVG(watch_time_sec) AS avg_watch_time_at_milestone,
    AVG(progress_percentage) AS avg_progress_percentage
FROM watch_progress_fact
WHERE event_date >= date_sub(current_date(), 7)
GROUP BY milestone
ORDER BY 
    CASE milestone
        WHEN '0-10%' THEN 1
        WHEN '10-25%' THEN 2
        WHEN '25-50%' THEN 3
        WHEN '50-75%' THEN 4
        WHEN '75-90%' THEN 5
        WHEN '90-100%' THEN 6
        WHEN '100%' THEN 7
    END;

-- ============================================
-- DEVICE AND SOURCE ANALYSIS
-- ============================================

-- Performance by Device Type
SELECT 
    device,
    COUNT(DISTINCT user_id) AS unique_users,
    COUNT(*) AS total_events,
    AVG(watch_time_sec) AS avg_watch_time,
    AVG(completion_percentage) AS avg_completion_rate,
    SUM(CASE WHEN event_type = 'subscribe' THEN 1 ELSE 0 END) AS subscriptions
FROM video_engagement_fact
WHERE event_date >= date_sub(current_date(), 7)
GROUP BY device
ORDER BY unique_users DESC;

-- Performance by Source
SELECT 
    source,
    COUNT(DISTINCT user_id) AS unique_users,
    COUNT(*) AS total_events,
    AVG(watch_time_sec) AS avg_watch_time,
    AVG(completion_percentage) AS avg_completion_rate,
    SUM(CASE WHEN event_type = 'subscribe' THEN 1 ELSE 0 END) AS subscriptions,
    ROUND(SUM(CASE WHEN event_type = 'subscribe' THEN 1 ELSE 0 END) * 100.0 / 
          NULLIF(COUNT(DISTINCT user_id), 0), 2) AS subscription_rate
FROM video_engagement_fact
WHERE event_date >= date_sub(current_date(), 7)
GROUP BY source
ORDER BY subscription_rate DESC;

-- ============================================
-- TOP PERFORMING VIDEOS
-- ============================================

-- Top Videos by Engagement
SELECT 
    e.video_id,
    v.video_title,
    v.creator_id,
    COUNT(DISTINCT e.user_id) AS unique_viewers,
    SUM(CASE WHEN e.event_type = 'watch_complete' THEN 1 ELSE 0 END) AS completions,
    AVG(e.completion_percentage) AS avg_completion_rate,
    SUM(CASE WHEN e.event_type = 'like' THEN 1 ELSE 0 END) AS likes,
    SUM(CASE WHEN e.event_type = 'comment' THEN 1 ELSE 0 END) AS comments,
    SUM(CASE WHEN e.event_type = 'subscribe' THEN 1 ELSE 0 END) AS subscriptions,
    (SUM(CASE WHEN e.event_type = 'like' THEN 1 ELSE 0 END) * 1 +
     SUM(CASE WHEN e.event_type = 'comment' THEN 1 ELSE 0 END) * 2 +
     SUM(CASE WHEN e.event_type = 'subscribe' THEN 1 ELSE 0 END) * 3) AS engagement_score
FROM video_engagement_fact e
LEFT JOIN video_dim v ON e.video_id = v.video_id
WHERE e.event_date >= date_sub(current_date(), 7)
GROUP BY e.video_id, v.video_title, v.creator_id
HAVING unique_viewers >= 10
ORDER BY engagement_score DESC
LIMIT 50;

-- ============================================
-- TIME-BASED ANALYSIS
-- ============================================

-- Hourly Engagement Patterns
SELECT 
    HOUR(event_timestamp) AS hour_of_day,
    COUNT(*) AS total_events,
    COUNT(DISTINCT user_id) AS unique_users,
    AVG(watch_time_sec) AS avg_watch_time
FROM video_engagement_fact
WHERE event_date >= date_sub(current_date(), 7)
GROUP BY HOUR(event_timestamp)
ORDER BY hour_of_day;

-- Day of Week Analysis
SELECT 
    DAYOFWEEK(event_timestamp) AS day_of_week,
    CASE DAYOFWEEK(event_timestamp)
        WHEN 1 THEN 'Sunday'
        WHEN 2 THEN 'Monday'
        WHEN 3 THEN 'Tuesday'
        WHEN 4 THEN 'Wednesday'
        WHEN 5 THEN 'Thursday'
        WHEN 6 THEN 'Friday'
        WHEN 7 THEN 'Saturday'
    END AS day_name,
    COUNT(*) AS total_events,
    COUNT(DISTINCT user_id) AS unique_users,
    AVG(watch_time_sec) AS avg_watch_time
FROM video_engagement_fact
WHERE event_date >= date_sub(current_date(), 30)
GROUP BY DAYOFWEEK(event_timestamp)
ORDER BY day_of_week;

