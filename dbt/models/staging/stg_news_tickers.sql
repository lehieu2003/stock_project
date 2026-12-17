select
    fnc.news_id,
    c.ticker,
    fnc.relevance_score,
    fnc.ticker_sentiment_score,
    fnc.ticker_sentiment_label
from {{ source('warehouse', 'fact_news_companies') }} fnc
join {{ source('warehouse', 'dim_companies') }} c on c.company_id = fnc.company_id
