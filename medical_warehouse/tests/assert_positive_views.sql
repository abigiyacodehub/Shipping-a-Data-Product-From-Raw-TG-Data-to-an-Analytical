-- Custom test: view_count and forward_count must be non-negative.
-- A non-empty result set causes this test to fail.
select *
from {{ ref('stg_telegram_messages') }}
where view_count < 0
   or forward_count < 0
