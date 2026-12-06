-- One row per existing product, including products with no active offers.
with active_offers as (
  select product_id, min(price) lowest_price, count(*) active_offer_count
  from {{ ref('fct_price_offer') }}
  where status='active'
  group by product_id
)
select p.product_id, a.lowest_price,
       cast(coalesce(a.active_offer_count, 0) as bigint) active_offer_count
from {{ ref('dim_product') }} p
left join active_offers a on p.product_id=a.product_id
