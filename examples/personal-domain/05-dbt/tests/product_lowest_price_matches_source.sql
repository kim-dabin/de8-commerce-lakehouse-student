-- Independent source aggregation catches stale, stopped or deleted minimum offers.
with expected as (
  select p.product_id, min(o.price) lowest_price, count(o.offer_id) active_offer_count
  from {{ source('silver', 'products') }} p
  left join {{ source('silver', 'price_offers') }} o
    on p.product_id=o.product_id and not o.is_deleted and o.status='active'
  where not p.is_deleted
  group by p.product_id
), actual as (
  select * from {{ ref('mart_product_lowest_price') }}
)
select e.product_id
from expected e left join actual a on e.product_id=a.product_id
where a.product_id is null
   or a.active_offer_count <> e.active_offer_count
   or a.active_offer_count is null
   or a.lowest_price <> e.lowest_price
   or (a.lowest_price is null and e.lowest_price is not null)
   or (a.lowest_price is not null and e.lowest_price is null)
union all
select a.product_id
from actual a left join expected e on a.product_id=e.product_id
where e.product_id is null
