-- ==========================================================================
-- Real-Time Crypto Sentiment Analyzer — Looker Studio SQL Queries
-- ==========================================================================
-- These queries are designed for Looker Studio (Custom Query connector).
-- Each query is a self-contained view ready for a chart or scorecard.
-- ==========================================================================

-- --------------------------------------------------------------------------
-- 1. Sentiment Distribution (Pie / Donut chart)
-- --------------------------------------------------------------------------
SELECT
  sentiment_label,
  COUNT(*) AS tweet_count,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER(), 1) AS percentage
FROM `crypto_sentiment.sentiment_results`
WHERE processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY sentiment_label
ORDER BY tweet_count DESC;

-- --------------------------------------------------------------------------
-- 2. Sentiment Over Time (Time series — 1-minute buckets)
-- --------------------------------------------------------------------------
SELECT
  TIMESTAMP_TRUNC(processing_timestamp, MINUTE) AS bucket,
  sentiment_label,
  COUNT(*) AS tweet_count
FROM `crypto_sentiment.sentiment_results`
WHERE processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY bucket, sentiment_label
ORDER BY bucket ASC;

-- --------------------------------------------------------------------------
-- 3. Top Cryptos by Tweet Volume (Bar chart)
-- --------------------------------------------------------------------------
SELECT
  symbol,
  crypto_currency,
  COUNT(*) AS tweet_count,
  ROUND(AVG(sentiment_compound), 3) AS avg_sentiment_score
FROM `crypto_sentiment.sentiment_results`
WHERE processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 6 HOUR)
GROUP BY symbol, crypto_currency
ORDER BY tweet_count DESC
LIMIT 10;

-- --------------------------------------------------------------------------
-- 4. Real-Time Scorecard — Positive Sentiment % (last 15 min)
-- --------------------------------------------------------------------------
SELECT
  ROUND(
    100.0 * COUNTIF(sentiment_label = 'Positive') / COUNT(*), 1
  ) AS positive_pct,
  COUNT(*) AS total_tweets,
  COUNTIF(sentiment_label = 'Positive') AS positive_count,
  COUNTIF(sentiment_label = 'Negative') AS negative_count,
  COUNTIF(sentiment_label = 'Neutral')  AS neutral_count
FROM `crypto_sentiment.sentiment_results`
WHERE processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 15 MINUTE);

-- --------------------------------------------------------------------------
-- 5. Most Bullish / Bearish Coins Right Now
-- --------------------------------------------------------------------------
SELECT
  symbol,
  crypto_currency,
  COUNT(*) AS tweet_count,
  ROUND(AVG(sentiment_compound), 3) AS avg_sentiment,
  COUNTIF(sentiment_label = 'Positive') AS bullish_tweets,
  COUNTIF(sentiment_label = 'Negative') AS bearish_tweets,
  ROUND(
    100.0 * COUNTIF(sentiment_label = 'Positive') / NULLIF(COUNTIF(sentiment_label IN ('Positive', 'Negative')), 0), 1
  ) AS bullish_ratio
FROM `crypto_sentiment.sentiment_results`
WHERE processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY symbol, crypto_currency
HAVING tweet_count >= 5
ORDER BY avg_sentiment DESC;

-- --------------------------------------------------------------------------
-- 6. Top Negative Tweets (table — used for drill-down / alerting)
-- --------------------------------------------------------------------------
SELECT
  processing_timestamp AS tweet_time,
  symbol,
  tweet_text,
  sentiment_compound,
  source
FROM `crypto_sentiment.sentiment_results`
WHERE sentiment_label = 'Negative'
  AND processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 MINUTE)
ORDER BY sentiment_compound ASC
LIMIT 20;

-- --------------------------------------------------------------------------
-- 7. Hourly Aggregated Summary (Bar chart or Table)
-- --------------------------------------------------------------------------
SELECT
  TIMESTAMP_TRUNC(processing_timestamp, HOUR) AS hour,
  COUNT(*) AS total_tweets,
  COUNTIF(sentiment_label = 'Positive') AS positive,
  COUNTIF(sentiment_label = 'Negative') AS negative,
  COUNTIF(sentiment_label = 'Neutral')  AS neutral,
  ROUND(AVG(sentiment_compound), 3)     AS avg_compound
FROM `crypto_sentiment.sentiment_results`
WHERE processing_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
GROUP BY hour
ORDER BY hour DESC;
