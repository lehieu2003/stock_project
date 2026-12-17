select
    news_id,
    news_hash,
    title,
    url,
    time_published,
    source,
    source_domain,
    overall_sentiment_score,
    overall_sentiment_label,
    loaded_at
from {{ source('warehouse', 'dim_news') }}
