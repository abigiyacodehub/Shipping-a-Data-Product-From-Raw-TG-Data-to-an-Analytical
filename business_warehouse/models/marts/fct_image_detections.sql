select
    {{ dbt_utils.generate_surrogate_key(['channel_username', 'message_id', 'image_path']) }} as image_detection_key,
    channel_username,
    message_id,
    image_path,
    case
        when image_path is not null then 'image_placeholder'
        else 'no_image'
    end as detection_label,
    case
        when image_path is not null then 1.0
        else 0.0
    end as confidence_score
from {{ ref('stg_telegram_messages') }}
where has_media = true
