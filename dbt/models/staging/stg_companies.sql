select company_id, ticker, name, exchange, sector, industry
from {{ source('warehouse', 'dim_companies') }}
