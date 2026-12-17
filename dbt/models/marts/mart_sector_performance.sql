select
    co.sector,
    co.industry,
    c.trading_date as date_value,
    avg(c.close - c.open) as avg_intraday_change,
    sum(c.volume) as total_volume
from {{ ref('stg_candles') }} c
join {{ ref('stg_companies') }} co on co.ticker = c.ticker
group by co.sector, co.industry, c.trading_date
