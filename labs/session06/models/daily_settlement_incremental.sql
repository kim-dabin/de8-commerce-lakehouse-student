-- 6회차 실습용 증분 모델: mart_daily_settlement와 같은 계산을 incremental(merge)로 만듭니다.
-- dbt/에는 넣지 않았습니다. ./labs/session06/lab.sh incremental이 임시 복사본 프로젝트에만 이 파일을 더해 실행합니다.
-- 처음 실행(또는 --full-refresh)은 모든 날짜를 만들고, 그 뒤 실행은 다시 볼 기간(lookback_days, 기본 3일)의
-- 주문일만 다시 계산해 order_date 기준으로 MERGE합니다. 그보다 오래된 날짜의 정정은 반영되지 않습니다.
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='order_date',
          file_format='iceberg', schema='session06') }}
select order_date, count(*) order_count, sum(paid) paid,
       sum(refunded) refunded, sum(net_paid) net_paid,
       current_timestamp() built_at
from {{ ref('mart_order_settlement') }}
{% if is_incremental() %}
where order_date >= date_sub(current_date(), {{ var('lookback_days', 3) }})
{% endif %}
group by order_date
