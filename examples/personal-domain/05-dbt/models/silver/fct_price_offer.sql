-- Keep stopped offers for analysis; exclude CDC deletes.
select offer_id, product_id, seller_id, price, status
from {{ source('silver', 'price_offers') }}
where not is_deleted
