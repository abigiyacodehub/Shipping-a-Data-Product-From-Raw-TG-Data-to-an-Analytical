with source as (
    select *
    from raw.telegram_messages
),

renamed as (
    select
        cast(channel_username as text) as channel_username,
        cast(channel_title as text) as channel_title,
        cast(message_id as integer) as message_id,
        cast(message_date as timestamptz) as message_timestamp,
        cast(message_date as date) as message_date,
        coalesce(cast(message_text as text), '') as message_text,
        coalesce(cast(views as integer), 0) as views,
        coalesce(cast(forwards as integer), 0) as forwards,
        coalesce(cast(has_media as boolean), false) as has_media,
        cast(image_path as text) as image_path
    from source
    where message_id is not null
)

select * from renamed
