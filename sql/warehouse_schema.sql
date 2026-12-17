CREATE SEQUENCE IF NOT EXISTS company_id_seq;
CREATE SEQUENCE IF NOT EXISTS news_id_seq;
CREATE SEQUENCE IF NOT EXISTS topic_id_seq;
CREATE SEQUENCE IF NOT EXISTS time_id_seq;
CREATE SEQUENCE IF NOT EXISTS news_topic_id_seq;
CREATE SEQUENCE IF NOT EXISTS news_company_id_seq;
CREATE SEQUENCE IF NOT EXISTS candle_id_seq;

CREATE TABLE IF NOT EXISTS dim_companies (
    company_id BIGINT PRIMARY KEY DEFAULT nextval('company_id_seq'),
    name TEXT,
    ticker TEXT NOT NULL UNIQUE,
    is_delisted BOOLEAN NOT NULL DEFAULT FALSE,
    category TEXT,
    currency TEXT,
    location TEXT,
    exchange TEXT,
    region TEXT,
    industry TEXT,
    sector TEXT,
    sic_industry TEXT,
    sic_sector TEXT
);

CREATE TABLE IF NOT EXISTS dim_news (
    news_id BIGINT PRIMARY KEY DEFAULT nextval('news_id_seq'),
    news_hash TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    url TEXT NOT NULL,
    time_published TIMESTAMP,
    authors TEXT,
    summary TEXT,
    source TEXT,
    source_domain TEXT,
    overall_sentiment_score DOUBLE,
    overall_sentiment_label TEXT,
    loaded_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS dim_topics (
    topic_id BIGINT PRIMARY KEY DEFAULT nextval('topic_id_seq'),
    topic_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_times (
    time_id BIGINT PRIMARY KEY DEFAULT nextval('time_id_seq'),
    date_value DATE NOT NULL UNIQUE,
    day_of_week INTEGER NOT NULL,
    day INTEGER NOT NULL,
    month INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    year INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_news_topics (
    news_topic_id BIGINT PRIMARY KEY DEFAULT nextval('news_topic_id_seq'),
    news_id BIGINT NOT NULL,
    topic_id BIGINT NOT NULL,
    relevance_score DOUBLE,
    UNIQUE (news_id, topic_id)
);

CREATE TABLE IF NOT EXISTS fact_news_companies (
    news_company_id BIGINT PRIMARY KEY DEFAULT nextval('news_company_id_seq'),
    news_id BIGINT NOT NULL,
    company_id BIGINT NOT NULL,
    relevance_score DOUBLE,
    ticker_sentiment_score DOUBLE,
    ticker_sentiment_label TEXT,
    UNIQUE (news_id, company_id)
);

CREATE TABLE IF NOT EXISTS fact_candles (
    candle_id BIGINT PRIMARY KEY DEFAULT nextval('candle_id_seq'),
    company_id BIGINT NOT NULL,
    time_id BIGINT NOT NULL,
    open DOUBLE NOT NULL,
    high DOUBLE NOT NULL,
    low DOUBLE NOT NULL,
    close DOUBLE NOT NULL,
    volume BIGINT NOT NULL,
    loaded_at TIMESTAMP DEFAULT current_timestamp,
    UNIQUE (company_id, time_id)
);

-- Warehouses created before loaded_at existed: add it in place. dbt source
-- freshness reads this column.
ALTER TABLE dim_news ADD COLUMN IF NOT EXISTS loaded_at TIMESTAMP DEFAULT current_timestamp;
ALTER TABLE fact_candles ADD COLUMN IF NOT EXISTS loaded_at TIMESTAMP DEFAULT current_timestamp;
