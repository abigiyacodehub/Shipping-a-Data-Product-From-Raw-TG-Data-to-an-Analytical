with detections as (
    select * from {{ source('raw', 'yolo_detections') }}
),

messages as (
    select message_id, channel_name, message_timestamp
    from {{ ref('stg_telegram_messages') }}
),

channels as (
    select channel_key, channel_name
    from {{ ref('dim_channels') }}
),

dates as (
    select date_key, full_date
    from {{ ref('dim_dates') }}
)

select
    det.message_id::integer              as message_id,
    c.channel_key,
    d.date_key,
    det.detected_class,
    det.confidence                       as confidence_score,
    det.image_category
from detections det
left join messages m
    on  det.message_id::integer = m.message_id
    and det.channel_name        = m.channel_name
left join channels c on det.channel_name     = c.channel_name
left join dates    d on m.message_timestamp::date = d.full_date
