select distinct
    cast(to_char(message_date, 'YYYYMMDD') as integer) as date_key,
    message_date,
    extract(year from message_date)::integer as year,
    extract(month from message_date)::integer as month,
    extract(day from message_date)::integer as day,
    extract(dow from message_date)::integer as day_of_week
from {{ ref('stg_telegram_messages') }}
