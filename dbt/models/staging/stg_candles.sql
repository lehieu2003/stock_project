select
    f.candle_id,
    c.ticker,
    t.date_value as trading_date,
    f.open,
    f.high,
    f.low,
    f.close,
    f.volume,
    f.loaded_at
from {{ source('warehouse', 'fact_candles') }} f
join {{ source('warehouse', 'dim_companies') }} c on c.company_id = f.company_id
join {{ source('warehouse', 'dim_times') }} t on t.time_id = f.time_id
