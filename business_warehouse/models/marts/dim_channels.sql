select
    row_number() over (order by channel_username) as channel_key,
    channel_username,
    max(channel_title) as channel_title,
    count(*) as observed_message_count
from {{ ref('stg_telegram_messages') }}
group by channel_username
