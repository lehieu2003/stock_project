-- OHLC must be internally consistent: low <= open/close <= high, all non-negative.
select *
from {{ ref('stg_candles') }}
where low < 0
   or high < low
   or open not between low and high
   or close not between low and high
