select
    store_id,
    count(*) as row_count
from {{ ref('presentation__gmv_by_store_category') }}
where store_id not in (1, 2, 3)
group by store_id
order by store_id
