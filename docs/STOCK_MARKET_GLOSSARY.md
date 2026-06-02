# Stock Market Glossary

This glossary explains the stock market terms used in this project.

## Company, Stock, And Ticker

`Company` is a listed business, for example Apple Inc.

`Stock` is the tradeable equity security of that company.

`Ticker` is the stock symbol used on an exchange.

Example:

```text
Company: Apple Inc.
Ticker: AAPL
Stock: Apple shares
```

## Exchange

An `exchange` is a stock market where securities are traded.

This project focuses on:

```text
NYSE
NASDAQ
```

Example:

```text
AAPL trades on NASDAQ
JPM trades on NYSE
```

## Region

`Region` is the market region, such as United States, Europe, or Asia.

This project focuses mainly on the United States market.

## OHLC And OHLCV

`OHLC` describes price movement for a trading period.

```text
O = Open  = opening price
H = High  = highest price
L = Low   = lowest price
C = Close = closing price
```

`OHLCV` adds volume:

```text
V = Volume = number of shares traded
```

Example:

```text
Ticker: AAPL
Date: 2025-06-03
Open: 200
High: 205
Low: 198
Close: 203
Volume: 50,000,000
```

## Volume

`Volume` is the number of shares traded during a period.

High volume often means the stock is receiving strong market attention.
One business requirement in this project is to find abnormal trading volume.

## Market Status

`Market status` describes whether a market is open or closed.

Example values:

```text
open
closed
```

## Trading Day

A `trading day` is a day when the market is open.

US stock markets usually trade Monday through Friday, excluding US market holidays.
Weekends and holidays usually do not have daily OHLCV records.

## End Of Day Data

`End of day data` is available after the trading session closes.

The current Massive/Polygon Stocks Basic plan provides end-of-day data, not realtime stock data.

## Historical Data

`Historical data` is past market data.

The current Massive/Polygon Stocks Basic plan provides two years of historical stock data.
Because of that, OHLCV ingestion should use dates inside the last two years.

As of 2026-06-02, a safe OHLCV start date is:

```text
2024-06-03
```

## Aggregates

`Aggregates` are price bars summarized over a time period.

Examples:

```text
1 day aggregate
1 minute aggregate
```

Daily OHLCV is a one-day aggregate.

## News Sentiment

`News sentiment` describes whether news is positive, negative, or neutral for the market or a ticker.

Alpha Vantage returns:

- news articles
- related tickers
- relevance scores
- sentiment scores
- sentiment labels

Example:

```text
ticker_sentiment_score = 0.32
ticker_sentiment_label = Somewhat-Bullish
```

This means the article is somewhat positive for that ticker.

## Bullish, Bearish, And Neutral

These terms describe market sentiment.

```text
Bullish = positive, expects price to rise
Bearish = negative, expects price to fall
Neutral = no clear positive or negative direction
```

The project PDF uses this sentiment scale:

```text
x <= -0.35        Bearish
-0.35 < x <= -0.15 Somewhat-Bearish
-0.15 < x < 0.15   Neutral
0.15 <= x < 0.35   Somewhat-Bullish
x >= 0.35          Bullish
```

## Sector And Industry

`Sector` is a broad business category.

`Industry` is a more specific category inside a sector.

Example:

```text
Sector: Technology
Industry: Consumer Electronics
Company: Apple Inc.
```

Another example:

```text
Sector: Financial Services
Industry: Banks
Company: JPMorgan Chase
```

## Delisted

A stock is `delisted` when it is removed from an exchange.

This can happen if a company no longer meets listing requirements, is acquired, goes private, or goes bankrupt.

## CIK, CUSIP, And SIC

These are identifiers and classification codes.

```text
CIK   = Central Index Key, used by the SEC
CUSIP = security identifier
SIC   = Standard Industrial Classification code
```

The project uses these fields to enrich company metadata.

## Data Mart

A `data mart` is a focused analytical dataset for a specific business question.

This project plans marts for:

- stock price trends
- ticker and topic sentiment
- abnormal volume
- sector and industry performance

## Project Data Summary

The project combines:

```text
Companies       -> ticker, exchange, sector, industry
Market status   -> region and exchange open/closed state
OHLCV           -> daily price and volume
News sentiment  -> sentiment by article, topic, and ticker
```

These datasets support analysis of:

```text
price trends
abnormal volume
market sentiment
sector and industry performance
```
