select
    ticker,
    trading_date as date_value,
    open,
    high,
    low,
    close,
    volume,
    close - open as intraday_change,
    case
        when close > open then 'up'
        when close < open then 'down'
        else 'flat'
    end as daily_direction
from {{ ref('stg_candles') }}
