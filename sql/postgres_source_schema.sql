CREATE SCHEMA IF NOT EXISTS source;

CREATE TABLE IF NOT EXISTS source.exchanges (
    exchange_id BIGSERIAL PRIMARY KEY,
    exchange_code TEXT NOT NULL UNIQUE,
    region TEXT,
    currency TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS source.industries (
    industry_id BIGSERIAL PRIMARY KEY,
    sector TEXT,
    industry TEXT,
    sic_sector TEXT,
    sic_industry TEXT,
    UNIQUE (sector, industry, sic_sector, sic_industry)
);

CREATE TABLE IF NOT EXISTS source.companies (
    company_id BIGSERIAL PRIMARY KEY,
    ticker TEXT NOT NULL UNIQUE,
    name TEXT,
    cik TEXT,
    cusip TEXT,
    exchange_id BIGINT REFERENCES source.exchanges(exchange_id),
    industry_id BIGINT REFERENCES source.industries(industry_id),
    is_delisted BOOLEAN NOT NULL DEFAULT FALSE,
    category TEXT,
    currency TEXT,
    location TEXT,
    raw_payload JSONB NOT NULL,
    source_updated_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS source.market_statuses (
    market_status_id BIGSERIAL PRIMARY KEY,
    market_type TEXT NOT NULL,
    region TEXT NOT NULL,
    primary_exchanges TEXT,
    local_open TIME,
    local_close TIME,
    current_status TEXT,
    raw_payload JSONB NOT NULL,
    snapshot_month TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (market_type, region, snapshot_month)
);
