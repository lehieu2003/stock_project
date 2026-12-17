select
    fnt.news_id,
    t.topic_name,
    fnt.relevance_score
from {{ source('warehouse', 'fact_news_topics') }} fnt
join {{ source('warehouse', 'dim_topics') }} t on t.topic_id = fnt.topic_id
