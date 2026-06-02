CREATE SCHEMA IF NOT EXISTS source;

CREATE TABLE IF NOT EXISTS source.regions (
    region_id BIGSERIAL PRIMARY KEY,
    region_name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS source.exchanges (
    exchange_id BIGSERIAL PRIMARY KEY,
    exchange_code TEXT NOT NULL UNIQUE,
    region_id BIGINT REFERENCES source.regions(region_id),
    market_type TEXT,
    local_open TIME,
    local_close TIME,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS source.industries (
    industry_id BIGSERIAL PRIMARY KEY,
    sector TEXT,
    industry TEXT,
    sic TEXT,
    sic_sector TEXT,
    sic_industry TEXT,
    fama_sector TEXT,
    fama_industry TEXT,
    UNIQUE (sector, industry, sic, sic_sector, sic_industry, fama_sector, fama_industry)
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
    region_id BIGINT NOT NULL REFERENCES source.regions(region_id),
    market_type TEXT NOT NULL,
    primary_exchanges TEXT,
    current_status TEXT,
    raw_payload JSONB NOT NULL,
    snapshot_month TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (region_id, market_type, snapshot_month)
);

CREATE INDEX IF NOT EXISTS idx_source_companies_exchange_id
    ON source.companies(exchange_id);

CREATE INDEX IF NOT EXISTS idx_source_companies_industry_id
    ON source.companies(industry_id);

CREATE INDEX IF NOT EXISTS idx_source_market_statuses_region_id
    ON source.market_statuses(region_id);
