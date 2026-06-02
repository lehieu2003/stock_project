CREATE OR REPLACE VIEW mart_price_trends AS
SELECT
    c.ticker,
    t.date_value,
    f.open,
    f.high,
    f.low,
    f.close,
    f.volume,
    f.close - f.open AS intraday_change,
    CASE
        WHEN f.close > f.open THEN 'up'
        WHEN f.close < f.open THEN 'down'
        ELSE 'flat'
    END AS daily_direction
FROM fact_candles f
JOIN dim_companies c ON c.company_id = f.company_id
JOIN dim_times t ON t.time_id = f.time_id;

CREATE OR REPLACE VIEW mart_ticker_sentiment AS
SELECT
    c.ticker,
    n.time_published,
    n.source,
    n.overall_sentiment_label,
    fnc.relevance_score,
    fnc.ticker_sentiment_score,
    fnc.ticker_sentiment_label
FROM fact_news_companies fnc
JOIN dim_news n ON n.news_id = fnc.news_id
JOIN dim_companies c ON c.company_id = fnc.company_id;

CREATE OR REPLACE VIEW mart_topic_sentiment AS
SELECT
    t.topic_name,
    n.time_published,
    n.overall_sentiment_score,
    n.overall_sentiment_label,
    fnt.relevance_score
FROM fact_news_topics fnt
JOIN dim_topics t ON t.topic_id = fnt.topic_id
JOIN dim_news n ON n.news_id = fnt.news_id;

CREATE OR REPLACE VIEW mart_abnormal_volume AS
WITH volume_baseline AS (
    SELECT
        company_id,
        avg(volume) AS avg_volume
    FROM fact_candles
    GROUP BY company_id
)
SELECT
    c.ticker,
    t.date_value,
    f.volume,
    b.avg_volume,
    CASE
        WHEN b.avg_volume = 0 THEN NULL
        ELSE f.volume / b.avg_volume
    END AS volume_ratio
FROM fact_candles f
JOIN volume_baseline b ON b.company_id = f.company_id
JOIN dim_companies c ON c.company_id = f.company_id
JOIN dim_times t ON t.time_id = f.time_id
WHERE b.avg_volume > 0
  AND f.volume >= b.avg_volume * 2;

CREATE OR REPLACE VIEW mart_sector_performance AS
SELECT
    c.sector,
    c.industry,
    dt.date_value,
    avg(f.close - f.open) AS avg_intraday_change,
    sum(f.volume) AS total_volume
FROM fact_candles f
JOIN dim_companies c ON c.company_id = f.company_id
JOIN dim_times dt ON dt.time_id = f.time_id
GROUP BY c.sector, c.industry, dt.date_value;
