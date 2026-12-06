-- One row per product that has not been deleted.
select product_id, product_name
from {{ source('silver', 'products') }}
where not is_deleted
