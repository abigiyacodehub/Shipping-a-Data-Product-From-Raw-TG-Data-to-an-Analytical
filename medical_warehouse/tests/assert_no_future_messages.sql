-- Custom test: no message should have a timestamp in the future.
-- A non-empty result set causes this test to fail.
select *
from {{ ref('stg_telegram_messages') }}
where message_timestamp > current_timestamp
