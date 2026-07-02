select *
from {{ ref('stg_telegram_messages') }}
where message_timestamp > current_timestamp
