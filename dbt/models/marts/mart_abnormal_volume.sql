with volume_baseline as (
    select ticker, avg(volume) as avg_volume
    from {{ ref('stg_candles') }}
    group by ticker
)
select
    c.ticker,
    c.trading_date as date_value,
    c.volume,
    b.avg_volume,
    case when b.avg_volume = 0 then null else c.volume / b.avg_volume end as volume_ratio
from {{ ref('stg_candles') }} c
join volume_baseline b on b.ticker = c.ticker
where b.avg_volume > 0
  and c.volume >= b.avg_volume * 2
