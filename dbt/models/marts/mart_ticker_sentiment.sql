select
    t.ticker,
    n.time_published,
    n.source,
    n.overall_sentiment_label,
    t.relevance_score,
    t.ticker_sentiment_score,
    t.ticker_sentiment_label
from {{ ref('stg_news_tickers') }} t
join {{ ref('stg_news') }} n on n.news_id = t.news_id
