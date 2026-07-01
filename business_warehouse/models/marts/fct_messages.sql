select
    {{ dbt_utils.generate_surrogate_key(['m.channel_username', 'm.message_id']) }} as message_key,
    c.channel_key,
    cast(to_char(m.message_date, 'YYYYMMDD') as integer) as date_key,
    m.channel_username,
    m.message_id,
    m.message_timestamp,
    m.message_text,
    length(m.message_text) as message_text_length,
    m.views,
    m.forwards,
    m.has_media
from {{ ref('stg_telegram_messages') }} as m
left join {{ ref('dim_channels') }} as c
    on m.channel_username = c.channel_username
