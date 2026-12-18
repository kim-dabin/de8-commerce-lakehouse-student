# 복합 키 선택 예시 — 판매자별 재고 `seller_stock`

키가 컬럼 둘 이상인 테이블을 Silver까지 연결하는 선택 예시입니다. 판매자 한 명이 여러 상품을 팔기 때문에 `seller_id`만으로는 한 행을 가리킬 수 없고, `(seller_id, product_id)`가 함께 키입니다. 공통 `MODELS`에는 들어 있지 않습니다. 내 도메인에 복합 키가 있을 때 이 파일들을 복사해 바꿔 씁니다.

**전제:** 상위 [개인 도메인 연결 예시](../README.md)의 적용 순서 1\~4, 6\~7번을 끝내 `products`가 원천과 Bronze에 있어야 합니다(`seller_stock.product_id`가 `products`를 참조합니다). dbt(5번)는 이 예시와 상관없습니다. 공통 파일은 개인 브랜치나 복사본에서 고칩니다.

모든 명령은 **저장소 폴더 맨 위에서** 칩니다.

## 적용 순서

1. **원천 테이블.** [`01-source-table.sql`](01-source-table.sql)을 실행합니다. `PRIMARY KEY (seller_id, product_id)`, `REPLICA IDENTITY FULL`, publication `cdc_lab` 추가까지 들어 있습니다. 빈 테이블로 둡니다.

   ```sh
   ./scripts/lab.sh exec -T source-db psql -v ON_ERROR_STOP=1 -U source -d app < examples/personal-domain/composite-key/01-source-table.sql
   ```

   `CREATE TABLE`, `ALTER TABLE`, `ALTER PUBLICATION`이 한 줄씩 나오면 됩니다.

2. **Debezium 포함 테이블과 토픽.** [`02-connector-topics.txt`](02-connector-topics.txt)의 두 줄을 `scripts/configure.py`의 `table.include.list`와 `scripts/bootstrap.sh`의 `for table in …` 줄에 반영합니다(기존 테이블은 그대로 둡니다). 마지막 토픽 생성 명령만 실행합니다. `Created topic cdc.public.seller_stock.`가 나오면 됩니다.
3. **Flink Bronze.** [`03-flink-bronze.sql`](03-flink-bronze.sql)의 DDL을 `flink/ingest.sql.template`의 `kafka_events` 앞에 넣고, `topic-pattern`을 교체하고, INSERT를 `EXECUTE STATEMENT SET` 안 `END;` 앞에 넣습니다. 그다음 상위 README 6번과 같은 작업 그래프 전환을 합니다.

   ```sh
   ./scripts/lab.sh exec -T runner python scripts/flink_state.py stop
   ./scripts/lab.sh exec -T runner python scripts/configure.py
   ./scripts/lab.sh exec -T runner python scripts/flink_state.py prepare --fresh-state
   ./scripts/lab.sh exec -T jobmanager /opt/flink/bin/sql-client.sh -f /workspace/.runtime/submit.sql
   ./scripts/lab.sh exec -T runner python scripts/flink_state.py check
   ```

   마지막 줄이 `RUNNING: <job id> (data validation is still required)`이면 됩니다. 커넥터 설정에 `public.seller_stock`이 들어갔는지는 [체크리스트](../CHECKLIST.md) 2번의 `table.include.list` 조회로 봅니다.
4. **MODELS.** [`04-silver-models.py`](04-silver-models.py)의 항목을 `scripts/pipeline.py`의 `MODELS` 딕셔너리 안에 넣습니다. 키 자리가 튜플 `("seller_id", "product_id")`입니다. 넣은 뒤 `./labs/session04/lab.sh check`에 `seller_stock  seller_id, product_id  …  Silver 테이블 없음: MERGE를 한 번 돌리면 생겨요` 줄이 생깁니다.
5. **변경 사례 세 단계.** [`05-create.sql`](05-create.sql) → [`06-update.sql`](06-update.sql) → [`07-delete.sql`](07-delete.sql)을 하나씩 실행하고, 단계마다 아래 "단계마다 할 일"을 반복합니다.

   ```sh
   ./scripts/lab.sh exec -T source-db psql -v ON_ERROR_STOP=1 -U source -d app < examples/personal-domain/composite-key/05-create.sql
   ```

## 단계마다 할 일

```sh
# 1) Bronze 행 수가 기대값(3 → 4 → 5)이 될 때까지 몇 초 간격으로 다시 칩니다
./scripts/lab.sh exec -T runner python scripts/pipeline.py --sql "SELECT count(*) FROM lake.bronze.seller_stock"
# 2) 다음 MERGE가 할 일 (조회만)
./labs/session04/lab.sh plan seller_stock
# 3) Silver MERGE
./scripts/lab.sh exec -T runner python scripts/pipeline.py --silver-only
# 4) Silver 행
./scripts/lab.sh exec -T runner python scripts/pipeline.py --sql "SELECT seller_id, product_id, stock, status, is_deleted, source_lsn, kafka_offset FROM lake.silver.seller_stock ORDER BY seller_id, product_id"
```

## 기대값

격리 환경에서 위 순서대로 실행해 나온 값입니다. `source_lsn`은 환경마다 다르므로 적지 않습니다. 새 토픽이라 `kafka_offset`은 0부터 시작합니다.

| 단계 | Bronze 행 수 / 새 행 (offset, op, stock/status) | `plan seller_stock` | MERGE 뒤 Silver |
|---|---|---|---|
| 05 신규 | 3 / 0 c 5/active, 1 c 3/active, 2 c 7/active | `insert 3 · update 0 · unchanged 0`, Silver 테이블이 아직 없다는 줄, 키는 `SELLER-A \| PD-001`처럼 표시 | 세 행, 모두 `is_deleted=false` |
| 06 수정 | 4 / 3 u 2/active | `SELLER-A \| PD-001  u  …  3  …  0  update` | SELLER-A·PD-001 stock 2, false. SELLER-A·PD-002는 7 그대로 |
| 07 삭제 | 5 / 4 d 3/active (`before` 값) | `SELLER-B \| PD-001  d  …  4  …  1  update` | SELLER-B·PD-001 stock 3, **true**. 행은 남습니다 |

삭제 뒤 `./labs/session04/lab.sh check`의 줄은 `seller_stock  seller_id, product_id  3  0  1  0 / 0 / 3  예`입니다. LSN까지 적은 실제 값은 [4회차 README의 시나리오](../../../labs/session04/README.md#시나리오-실제-값--seller_stock-복합-키)에 있습니다.

## 복합 키에서 달라지는 것

- `refresh()`가 `PARTITION BY seller_id, product_id`, `ON t.seller_id=s.seller_id AND t.product_id=s.product_id`로 SQL을 만듭니다. 고칠 코드는 `MODELS` 항목 하나뿐입니다.
- 키 컬럼 중 하나라도 NULL인 Bronze 행은 `WHERE rn=1 AND seller_id IS NOT NULL AND product_id IS NOT NULL`에서 빠집니다. 원천 PK라면 NULL이 올 수 없습니다.
- 키당 한 행 확인 SQL도 두 컬럼으로 묶습니다: `SELECT seller_id, product_id, count(*) FROM lake.silver.seller_stock GROUP BY seller_id, product_id HAVING count(*) <> 1;` (0행이어야 합니다)
