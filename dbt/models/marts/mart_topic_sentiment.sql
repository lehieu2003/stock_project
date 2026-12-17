select
    t.topic_name,
    n.time_published,
    n.overall_sentiment_score,
    n.overall_sentiment_label,
    t.relevance_score
from {{ ref('stg_news_topics') }} t
join {{ ref('stg_news') }} n on n.news_id = t.news_id
