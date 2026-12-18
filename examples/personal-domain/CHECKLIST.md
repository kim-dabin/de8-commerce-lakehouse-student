# 개인 테이블 연결 체크리스트

공통 예제를 완료한 별도 실행 환경에 적용합니다. 아래 `<table>`, `<pk>`는 자기 테이블명과 업무 키로 치환합니다. 일반형과 `price_offers` 예를 함께 확인하고 `products`에도 같은 연결을 수행합니다. 검색 문자열은 현재 공통 파일 기준이며 `connection-anchors.json`과 정합성 테스트로 확인합니다. 아래 명령·SQL의 실제 환경 실행은 확인 전입니다.

## 1. 원천

- [ ] 고칠 파일은 `sql/01-source.sql`입니다. `CREATE TABLE orders (`, `ALTER TABLE orders REPLICA IDENTITY FULL;`, `CREATE PUBLICATION cdc_lab FOR TABLE orders, payments, refunds;`를 검색합니다. 기존 publication 생성 구문을 중복 실행하지 않고 뒤에 ALTER를 추가합니다.
- [ ] 일반형은 `CREATE TABLE <table> (<pk> text PRIMARY KEY, ...); ALTER TABLE <table> REPLICA IDENTITY FULL; ALTER PUBLICATION cdc_lab ADD TABLE <table>;`입니다. 예시는 `01-source-tables.sql`의 `price_offers`와 `offer_id`입니다.
- [ ] 이미 실행 중인 DB에는 `01-source-tables.sql`을 psql로 적용합니다. 시작 INSERT는 수집 준비 후 `06-seed-create.sql`로 수행합니다.

원천에서 다음 SQL을 조회합니다. 일반형의 replica identity 결과 `f`, publication 포함 1행을 확인합니다. 예시 원천은 빈 테이블로 시작합니다.

```sql
SELECT relreplident FROM pg_class WHERE oid='public.<table>'::regclass;
SELECT * FROM pg_publication_tables WHERE pubname='cdc_lab' AND tablename='<table>';
SELECT relreplident FROM pg_class WHERE oid='public.price_offers'::regclass;
SELECT * FROM pg_publication_tables WHERE pubname='cdc_lab' AND tablename='price_offers';
SELECT * FROM price_offers ORDER BY offer_id;
```

## 2. Debezium

- [ ] 고칠 파일은 `scripts/configure.py`입니다. `"table.include.list": "public.orders,public.payments,public.refunds"`와 `"publication.name": "cdc_lab"`을 검색합니다.
- [ ] 일반형은 기존 `table.include.list` 문자열에 `,public.<table>`을 추가합니다. 예시는 `02-connector-topics.txt`처럼 `public.products,public.price_offers`를 더합니다. 목록 전체를 새 테이블 하나로 교체하지 않습니다.
- [ ] README의 정지·설정·재제출 절차 중 `configure.py`를 실행한 뒤 아래 명령으로 설정과 상태를 확인합니다. 일반형은 응답의 `table.include.list`에 `public.<table>`이 있는지, 예시는 `public.price_offers`가 있는지 확인합니다. connector와 task 모두 RUNNING인지 확인합니다.

```sh
./scripts/lab.sh exec -T runner python -c 'import requests; r=requests.get("http://connect:8083/connectors/source-postgres/config"); r.raise_for_status(); print(r.json()["table.include.list"])'
./scripts/lab.sh exec -T runner python -c 'import requests; r=requests.get("http://connect:8083/connectors/source-postgres/status"); r.raise_for_status(); print(r.json())'
```

## 3. Kafka 토픽

- [ ] 고칠 파일은 `scripts/bootstrap.sh`입니다. `for table in orders payments refunds; do`를 검색합니다. 일반형은 루프에 `<table>`을 더하고, 예시는 `products price_offers`를 더합니다. 기존 토픽을 유지합니다.
- [ ] 현재 실행 환경에서는 `02-connector-topics.txt` 마지막 루프만 실행하여 토픽을 준비합니다. 다음 명령의 일반형과 예시에서 `PartitionCount: 1`을 확인합니다.

```sh
./scripts/lab.sh exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic 'cdc.public.<table>'
./scripts/lab.sh exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic cdc.public.price_offers
```

## 4. Flink Bronze

- [ ] 고칠 파일은 `flink/ingest.sql.template`입니다. `CREATE TABLE IF NOT EXISTS lake.bronze.orders (`, `'topic-pattern'='cdc.public.(orders|payments|refunds)'`, `EXECUTE STATEMENT SET`을 검색합니다.
- [ ] 일반형은 `lake.bronze.<table>` DDL, 정규식의 `|<table>`, statement set 내부 `INSERT INTO lake.bronze.<table> ... WHERE ... topic = 'cdc.public.<table>'` 세 곳입니다. 예시는 `03-flink-bronze.sql`의 `price_offers`입니다. `payload IS NOT NULL`을 유지합니다.
- [ ] README의 계획된 그래프 전환을 수행합니다. 새 sink·구독·완료 checkpoint를 확인하고 시작 데이터를 넣습니다. 일반형과 예시는 다음 조회로 원문과 누적 건수를 확인합니다.

```sql
SELECT count(*) FROM lake.bronze.<table>;
SELECT payload, topic, partition_id, kafka_offset FROM lake.bronze.<table> ORDER BY kafka_offset;
SELECT count(*) FROM lake.bronze.price_offers;
SELECT payload, topic, partition_id, kafka_offset FROM lake.bronze.price_offers ORDER BY kafka_offset;
```

원문 이벤트 확인 명령입니다. 일반형은 토픽 끝의 `<table>`을 바꿉니다. 예시 삭제 시 `d`와 null tombstone을 구분하고, Bronze에는 tombstone이 들어가지 않는지 확인합니다.

```sh
./scripts/lab.sh exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic 'cdc.public.<table>' --from-beginning --timeout-ms 10000 --property print.key=true
./scripts/lab.sh exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic cdc.public.price_offers --from-beginning --timeout-ms 10000 --property print.key=true
```

## 5. Silver 현재 상태

- [ ] 고칠 파일은 `scripts/pipeline.py`입니다. `MODELS = {`, `CREATE TABLE IF NOT EXISTS lake.silver.{table}`, `MERGE INTO lake.silver.{table}`, `get_json_object(payload, '$.op')='d'`를 검색합니다.
- [ ] 일반형은 `"<table>": ("<pk>", {"<pk>": "STRING", ...})`입니다. 복합 키는 `"<table>": (("<pk1>", "<pk2>"), {...})`처럼 튜플로 적고, 키 컬럼 중 하나라도 NULL인 행은 Silver에서 빠집니다. 예시는 `04-silver-models.py`의 `price_offers`·`offer_id`·BIGINT 가격입니다. DDL·MERGE 자체는 기존 반복 처리가 담당합니다. DELETE의 before, 상태 변경의 after를 사용하며 삭제 처리 코드를 따로 바꾸지 않습니다.
- [ ] Bronze 기대 이벤트가 commit된 다음 `./scripts/lab.sh exec -T runner python scripts/pipeline.py --silver-only`를 실행합니다. 아래 일반형·예시에서 키당 1행인지, DELETE 시 행을 보존하며 삭제 표시가 생기는지 확인합니다.

```sql
SELECT <pk>, count(*) FROM lake.silver.<table> GROUP BY <pk> HAVING count(*)<>1;
-- 복합 키: GROUP BY <pk1>, <pk2>
SELECT * FROM lake.silver.<table> ORDER BY <pk>;
SELECT offer_id, count(*) FROM lake.silver.price_offers GROUP BY offer_id HAVING count(*)<>1;
SELECT offer_id, price, status, is_deleted, source_lsn, kafka_offset FROM lake.silver.price_offers ORDER BY offer_id;
```

## 6. dbt sources

- [ ] 고칠 파일은 `dbt/models/sources.yml`입니다. `  - name: silver`와 `    tables:`를 검색합니다.
- [ ] 일반형은 기존 `silver.tables`에 `- name: <table>`과 `config.meta` 내부 `role: internal`, `created_by: scripts/pipeline.py`, `built_by_dbt: false`를 추가합니다. 예시는 `05-dbt/sources-additions.yml`의 `price_offers`입니다. 소스 파일 전체를 교체하지 않습니다.
- [ ] `./scripts/lab.sh exec -T runner dbt ls --project-dir dbt --profiles-dir dbt --resource-type source`로 `silver.<table>`이 있는지 확인합니다. 예시는 `silver.price_offers`입니다.

## 7. dbt 모델·테스트

- [ ] 고칠 위치는 `dbt/models/silver/`, `dbt/models/gold/`, `dbt/tests/`입니다. 기존 예제로 `dbt/models/silver/_silver__models.yml`의 `contract: {enforced: true}`, `dim_order.sql`의 `source('silver','orders')`, `mart_order_settlement.sql`의 `ref('dim_order')`, `dbt/tests/settlement_balance.sql`의 `ref('mart_order_settlement')`를 검색합니다.
- [ ] 일반형은 `source('silver','<table>')`를 읽는 `dim_*`·`fct_*`, 이를 `ref()`로 읽는 `mart_*`, 계약·컬럼 타입·테스트·역할입니다. 비즈니스 오너·기술 오너는 카탈로그(OpenMetadata)에서 관리하며 dbt `meta`에는 기록하지 않습니다. 예시는 `05-dbt/`의 `dim_product`, `fct_price_offer`, `mart_product_lowest_price`입니다. 모델 파일은 같은 silver/gold 폴더에 넣어 기존 스키마 설정을 받습니다.
- [ ] 일반형은 `dbt build --select +<mart_model>`로 선행 모델과 테스트를 확인합니다. 예시는 아래와 같습니다. 각 변경 단계마다 반복하며 singular 테스트가 0행을 반환하는지 확인합니다.

```sh
./scripts/lab.sh exec -T runner dbt build --project-dir dbt --profiles-dir dbt --select +mart_product_lowest_price
./scripts/lab.sh exec -T runner dbt test --project-dir dbt --profiles-dir dbt --select product_lowest_price_matches_source
```

- [ ] 일반형은 `SELECT * FROM lake.gold.<mart_model>`로 정의한 지표를 대조합니다. 예시는 `08-verify-layers.sql`과 README 기대값 표를 사용합니다. PD-002의 null 최저가·0건도 확인합니다.
