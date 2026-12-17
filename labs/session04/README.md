# 4회차 — Bronze 이력에서 Silver 현재 상태로

**목표: 같은 키의 여러 변경에서 현재 상태 한 행을 만들고, 다시 돌려도 결과가 같다는 것을 확인한다.** Bronze에 쌓인 c·u·d 원문에서 키마다 최신 버전 하나를 고르고(LSN, 같으면 offset), Spark SQL `MERGE INTO`로 Silver에 반영하는 공통 예제 코드 [`scripts/pipeline.py`](../../scripts/pipeline.py)의 `refresh()`를 읽고 실행 결과와 대조합니다. 오늘부터 같은 일을 내 도메인 테이블에 적용합니다.

## 수업 형식

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다. 1부 개념 → 휴식 → 2부 Explorer 대조 → 내 도메인 Silver 만들기 → 예측·질의 순서로 진행합니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 학생은 결과를 보기 전에 먼저 예측하고, 화면의 실제 결과와 대조합니다. 오늘 예측 칸은 워크시트 [B]의 세 곳입니다.
- 수업 중에는 Docker를 띄우지 않고 파일도 제출하지 않습니다. 관찰 메모는 선택입니다.
- 오늘은 강사가 [`demo.sh`](demo.sh)와 같은 변경(새 `s04-` 키의 환불을 세 번 바꾸기)을 넣고, Silver MERGE를 두 번 실행합니다. 1회차의 세 사례(`s01-demo-c`·`s01-demo-u`·`s01-demo-d`)는 바꾸지 않고 읽기만 합니다.

## 수업 전 준비

1. 저장소 폴더에서 최신 자료를 받습니다.

   ```bash
   git pull --ff-only
   ```

2. [`sql/student-worksheet.sql`](sql/student-worksheet.sql)을 편집기에 열어 둡니다. 수업 중에는 이 파일 하나만 씁니다. [D]만 Spark SQL이므로 파일 전체를 한 번에 실행하지 않습니다.
3. [`scripts/pipeline.py`](../../scripts/pipeline.py)의 `refresh()`를 한 번 훑어봅니다. 30줄이 안 되고, 오늘 1부가 이 함수를 위에서부터 읽습니다.
4. 3회차에 정한 내 도메인 설계서([개인 프로젝트 설계서](../../docs/project-template.md))를 열어 둡니다. 원천 테이블마다 업무 키와 삭제의 의미가 적혀 있어야 합니다.

## 1부 · 개념

### 오늘 보는 구간

3회차까지 PostgreSQL의 변경이 Bronze에 한 행씩 쌓이는 과정을 봤습니다. 오늘은 Bronze → Silver 구간입니다.

| 층 | 무엇의 기준인가 | 한 행의 의미 | 이 저장소의 테이블 |
|---|---|---|---|
| Bronze | **Bronze 원천 사실 SSOT** | 변경 이벤트 하나(c·u·d, op=r 포함). 이력 전부를 append만 합니다. | `lake.bronze.orders`, `payments`, `refunds` |
| Silver | **Silver 엔티티 상태 SSOT** | 업무 키 하나의 현재 상태. 키마다 한 행입니다. | `lake.silver.orders`, `payments`, `refunds` |
| Gold | **Gold 비즈니스 지표 SSOT** | 정의된 지표 한 줄(주문별·일별 정산 등) | `lake.gold.mart_*` (5회차) |

- Bronze는 "무슨 일이 일어났는가"를 잃지 않는 것이 목적입니다. 같은 환불이 세 번 바뀌면 세 행입니다.
- Silver는 "지금 어떤 상태인가"에 답합니다. 같은 환불은 한 행이고, 마지막 변경의 값을 가집니다.
- Silver는 Bronze로부터 언제든 다시 만들 수 있습니다. 그래서 Silver의 규칙(어느 버전이 최신인가, 삭제를 어떻게 남기는가)은 코드 한 곳에 있어야 하고, 그 코드가 `refresh()`입니다.

### refresh()가 하는 일

`refresh()`는 [`MODELS`](../../scripts/pipeline.py)에 적힌 테이블마다 같은 순서로 SQL 세 개를 실행합니다. 공통 예제의 `MODELS`는 이렇습니다.

```python
MODELS = {
    "orders": ("order_id", {"order_id":"STRING", "ordered_at":"TIMESTAMP", "status":"STRING"}),
    "payments": ("payment_id", {"payment_id":"STRING", "order_id":"STRING", "amount":"BIGINT", "status":"STRING"}),
    "refunds": ("refund_id", {"refund_id":"STRING", "payment_id":"STRING", "amount":"BIGINT", "status":"STRING"}),
}
```

| 순서 | SQL | 하는 일 |
|---|---|---|
| 1 | `CREATE TABLE IF NOT EXISTS lake.silver.<테이블>` | 업무 컬럼 + `is_deleted`, `source_lsn`, `kafka_offset`, `source_ts_ms`로 Silver 테이블을 만듭니다. 있으면 그대로 둡니다. |
| 2 | `CREATE OR REPLACE TEMP VIEW incoming_<테이블>` | Bronze **전체**를 읽어 키마다 최신 버전 한 행을 고릅니다. |
| 3 | `MERGE INTO lake.silver.<테이블> t USING incoming_<테이블> s` | 고른 행을 Silver에 넣거나 바꿉니다. |

`refresh()`가 도는 때는 `bootstrap.sh`의 마지막 단계, `./labs/session01/lab.sh <키> refresh`, 그리고 직접 실행하는 `./scripts/lab.sh exec -T runner python scripts/pipeline.py`입니다. `--silver-only`를 붙이면 Silver까지만 하고 dbt(Gold)는 건너뜁니다. 기본 환경에는 이것을 주기적으로 돌리는 작업이 없습니다(8회차 Airflow). **돌리기 전까지 Silver는 Bronze보다 뒤처져 있습니다.**

### 원문에서 한 행 꺼내기 — 삭제는 before에서

```sql
CASE WHEN get_json_object(payload, '$.op')='d'
     THEN get_json_object(payload,'$.before') ELSE get_json_object(payload,'$.after') END row_json,
get_json_object(payload,'$.op')='d' is_deleted,
COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1) source_lsn,
kafka_offset, CAST(get_json_object(payload,'$.source.ts_ms') AS BIGINT) source_ts_ms
```

- c·u·r은 `after`에, d는 `before`에 행의 값이 있습니다(2회차). 그래서 삭제 이벤트에서도 키와 마지막 값을 꺼낼 수 있습니다.
- 이 예제의 원천 테이블은 `REPLICA IDENTITY FULL`이라 삭제의 `before`에 행 전체가 옵니다. DEFAULT였다면 `before`에 PK만 있고 나머지 컬럼은 비어서 Silver의 삭제 행에도 빈 값이 들어갑니다.
- `MODELS`의 컬럼마다 `CAST(get_json_object(row_json, '$.<컬럼>') AS <타입>)`으로 타입을 붙입니다. JSON 필드 이름이 곧 원천 컬럼 이름입니다.
- `source.lsn`이 없으면 `-1`로 두어 어떤 버전보다도 오래된 것으로 봅니다.
- tombstone(value가 null인 메시지)은 3회차에 본 것처럼 Bronze에 들어오지 않으므로 여기서 따로 거르지 않습니다.

### 같은 키의 최신 버전 고르기 — LSN, 같으면 offset

```sql
row_number() OVER(PARTITION BY <키> ORDER BY source_lsn DESC, kafka_offset DESC) rn
... WHERE rn=1 AND <키> IS NOT NULL
```

- **LSN이 먼저입니다.** LSN은 PostgreSQL WAL 안의 위치라서, 원천에서 그 변경이 일어난 순서를 그대로 나타냅니다(2회차).
- **offset은 LSN이 같을 때만 봅니다.** 같은 LSN의 이벤트가 두 번 있다는 것은 같은 변경이 두 번 전달된 경우입니다. 내용이 같으므로 어느 쪽을 골라도 결과가 같고, 순서를 하나로 정하기 위해 offset이 큰 쪽을 씁니다.
- offset만 보면 안 되는 이유: 재전달된 옛 이벤트는 **더 큰 offset**으로 Kafka에 다시 들어옵니다. offset만 보면 옛 값이 최신이 됩니다. 2부의 가상 입력 예제에서 확인합니다.
- 이 규칙은 원천 DB 하나, 토픽마다 파티션 하나인 이 환경의 범위에서 맞습니다. offset은 파티션 안에서만 순서가 있고, LSN은 원천 DB 하나 안에서만 비교할 수 있습니다.

### 중복 전달 — at-least-once와 그 제거

- Debezium(Kafka Connect)은 Kafka에 이벤트를 쓰고, "어디까지 보냈는지"(LSN)는 주기적으로 따로 저장합니다. 정상 종료라면 마지막 위치를 저장하고 멈추므로 중복이 없습니다. 비정상 종료되면 다시 시작할 때 마지막으로 저장한 위치부터 다시 보내므로, 이미 보낸 이벤트가 한 번 더 Kafka에 들어갈 수 있습니다. 빠지지는 않지만 두 번 들어갈 수 있다는 뜻에서 at-least-once입니다.
- 3회차의 Flink `EXACTLY_ONCE`는 "Kafka에 있는 메시지를 Bronze에 한 번씩 쓴다"는 뜻입니다. Kafka에 이미 두 번 들어간 이벤트는 Bronze에도 두 행이 됩니다.
- 그래서 중복은 Bronze가 아니라 Silver에서 처리합니다. 같은 키의 버전 중 하나만 고르면 중복은 자연히 하나로 줄어듭니다. **Bronze 행을 지우지 않습니다.** Bronze는 원천 사실을 그대로 남기는 층입니다.

### 삭제를 is_deleted로 남기는 이유

`MERGE`에는 `DELETE` 분기가 없습니다. 삭제 이벤트가 최신 버전이면 그 키의 행을 `UPDATE`로 바꾸고 `is_deleted=true`가 됩니다. 값은 삭제 직전의 `before` 값입니다.

- **다시 살아나지 않게:** 행을 지우면 Silver는 그 키를 기억하지 못합니다. Bronze 전체를 다시 읽는 지금 코드라면 다음 MERGE에서 그 삭제 이벤트가 "없는 키"로 다시 INSERT되고, 새로 들어온 Bronze만 읽는 방식이라면 늦게 온 옛 버전이 그 키를 되살릴 수 있습니다. 삭제 행이 남아 있으면 Silver가 그 키의 마지막 LSN을 기억하므로 둘 다 막힙니다.
- **삭제도 사실입니다:** "철회된 환불이 있었다"는 것을 Gold가 셀 수 있습니다. 공통 예제의 dbt 모델은 `where not r.is_deleted`로 현재 유효한 환불만 씁니다(5회차).
- 같은 PK로 다시 INSERT하면 더 큰 LSN의 c 이벤트가 최신이 되어 `is_deleted=false`로 돌아옵니다.

### MERGE INTO — matched와 not matched

```sql
MERGE INTO lake.silver.<테이블> t USING incoming_<테이블> s ON t.<키>=s.<키>
  WHEN MATCHED AND (s.source_lsn > t.source_lsn OR (s.source_lsn=t.source_lsn AND s.kafka_offset>t.kafka_offset))
  THEN UPDATE SET ...
  WHEN NOT MATCHED THEN INSERT (...) VALUES (...)
```

| 경우 | 조건 | 결과 |
|---|---|---|
| Silver에 없는 키 | `NOT MATCHED` | INSERT. 새 키가 한 행 생깁니다. |
| Silver에 있고 Bronze에 더 새로운 버전 | `MATCHED` + LSN이 더 큼(또는 같은 LSN에 더 큰 offset) | UPDATE. 모든 컬럼을 새 버전으로 바꿉니다. 삭제도 여기입니다. |
| Silver에 있고 같은 버전 | `MATCHED`지만 조건이 거짓 | 아무 분기도 타지 않습니다. 값이 그대로입니다. |
| Silver가 더 새로운 버전을 이미 가짐 | `MATCHED`지만 조건이 거짓 | 그대로입니다. **늦게 온 옛 버전이 최신을 덮지 않습니다.** |

- `incoming`이 이미 Bronze 전체에서 최신을 고르므로, 지금 코드에서는 `s`가 `t`보다 오래된 경우가 평소에는 생기지 않습니다. 이 조건은 입력 범위가 바뀌어도(예: 새로 들어온 Bronze만 읽는 증분 처리, 6회차) Silver가 뒤로 돌아가지 않게 하는 안전장치입니다.
- `ON t.<키>=s.<키>`의 키가 Silver에서 한 행만 가리켜야 합니다. `incoming`이 키마다 한 행이고, Silver도 이 MERGE로만 채우므로 키당 한 행이 유지됩니다.

### 다시 돌려도 결과가 같다 — 멱등

새 변경이 없는 상태에서 `refresh()`를 다시 돌리면 `incoming`은 지난번과 같은 행을 고르고, 모든 키가 "같은 버전"이라 INSERT도 UPDATE도 일어나지 않습니다. 몇 번을 돌려도 Silver의 행 수와 값이 같습니다. 이것이 이 MERGE가 멱등(idempotent)한 이유이고, 실패한 실행을 그냥 다시 돌려도 되는 근거입니다.

- **멱등은 결과에 대한 말입니다.** 쓰기가 없다는 뜻은 아닙니다. 이 환경의 Iceberg MERGE는 기본값인 copy-on-write라서, ON 조건에 걸린 행이 든 데이터 파일을 통째로 다시 씁니다. 그래서 새 변경이 없어도 MERGE마다 `overwrite` snapshot이 하나 생기고, `deleted-records`와 `added-records`가 같습니다. 2부에서 확인합니다.
- `refresh()`는 Bronze 전체를 매번 읽습니다. Bronze가 커질수록 느려집니다. 읽는 범위를 줄이는 것은 6회차(증분·재처리), 작은 파일과 snapshot 정리는 7회차에서 다룹니다.

## 2부 · Explorer 대조

조회마다 **예측 → 실행 → 대조** 순서로 진행합니다. 예측은 워크시트 [B]의 세 칸에 적습니다.

### Silver는 언제 바뀌나 — 실습 1

1. `4회차 · Bronze 이력과 Silver 현재 상태 · 테이블별 행 수와 키 수`를 실행합니다. `bronze_events`는 변경 수, `bronze_keys`는 키 수, `silver_rows`는 Silver 행 수입니다.
2. `bronze_keys`와 `silver_rows`가 다르면 Bronze에 들어왔지만 아직 MERGE되지 않은 키가 있는 것입니다. 3회차에 넣은 `s03-` 키가 여기에 해당하는지 봅니다.

### 한 키의 버전과 Silver 한 행 — 예측 1, 실습 2·3

먼저 예측합니다. 철회 사례 `s01-demo-d-r1`은 Bronze에 세 행입니다. Silver에는 몇 행이고, `amount`와 `is_deleted`는 무엇일까요?

1. `4회차 · 철회 사례 한 키 · Bronze 버전 셋과 Silver 한 행`을 실행합니다. `version_rank` 1인 Bronze 행과 Silver 행의 `source_lsn`·`kafka_offset`·`amount`를 비교합니다.
2. `4회차 · 키별 최신 버전 고르기 · LSN 다음 offset`으로 모든 환불 키의 순위를 봅니다. 키마다 `version_rank` 1이 정확히 하나이고, 그 행만 MERGE의 입력이 됩니다.

### offset만 보면 생기는 일 — 예측 2, 실습 4

먼저 예측합니다. 한 키에 offset 10(LSN 400, 20,000원)과 offset 11(LSN 500, 30,000원)이 들어온 뒤, 커넥터가 비정상 종료 후 다시 시작하며 LSN 400 이벤트를 offset 12로 한 번 더 보냈습니다. offset이 가장 큰 행을 최신으로 고르면 금액은 얼마일까요? LSN을 먼저 보면요?

1. `4회차 · 재전달 가상 입력 · offset 순서와 LSN 순서`를 실행합니다. 이 예제는 Bronze가 아니라 SQL 안에 적은 **가상 입력**입니다. LSN 값도 설명용 숫자입니다.
2. `1 재전달 도중`에서 `rank_offset_only` 1은 offset 12(20,000원), `rank_lsn_then_offset` 1은 offset 11(30,000원)입니다.
3. `2 재전달 끝`에서는 LSN 500이 offset 11과 13에 두 번 있습니다. LSN이 같으니 offset이 큰 13이 1위지만, 내용이 같아 결과는 같습니다. 중복은 이렇게 하나로 줄어듭니다.

### MERGE가 할 일 미리 보기 — 실습 5·6

1. 강사가 `demo.sh`와 같은 변경을 넣습니다. 새 `s04-` 키의 주문·결제와, 같은 키의 환불 20,000원 생성 → 30,000원 정정 → 25,000원 재정정입니다. Bronze에 세 버전이 보일 때까지 기다립니다.
2. `4회차 · MERGE 미리보기 · 키별 insert·update·unchanged`를 실행합니다. MERGE를 하지 않고 SELECT로만, `refresh()`와 같은 규칙으로 키마다 `insert`·`update`·`unchanged`를 계산합니다. 새 `s04-` 키와 아직 반영되지 않은 키가 `insert`로 나와야 합니다.
3. `4회차 · Silver 점검 · 키당 한 행과 다음 MERGE가 바꿀 키`로 세 테이블을 함께 봅니다. `silver_rows`와 `silver_keys`가 같으면 키당 한 행입니다. `next_insert`·`next_update`는 다음 MERGE가 바꿀 키 수입니다.

### MERGE를 두 번 — 예측 3, 실습 7·8

먼저 예측합니다. 새 변경이 없는 상태에서 MERGE를 한 번 더 돌리면 Silver의 행 수와 값은 바뀔까요? snapshot은 늘어날까요?

1. 강사가 Silver MERGE를 실행합니다(`pipeline.py --silver-only`). 실습 5·6을 다시 실행하면 모든 키가 `unchanged`, `next_insert`·`next_update`가 0입니다.
2. 강사가 같은 MERGE를 한 번 더 실행합니다. 실습 5·6의 결과는 그대로입니다.
3. `4회차 · Silver MERGE commit 이력 · 다시 돌려도 행은 그대로`를 실행합니다. MERGE 한 번에 테이블마다 snapshot이 하나씩 생깁니다. 두 번째 MERGE의 snapshot은 `overwrite`이고 `deleted_records`와 `added_records`, `total_records`가 모두 같습니다. 파일은 다시 썼지만 행은 그대로입니다.
4. `4회차 · demo.sh 사례 · s04- 키의 버전과 Silver 행`으로 새 키를 봅니다. Bronze 세 버전 중 `version_rank` 1(25,000원)만 Silver에 한 행으로 있습니다.

Silver가 비어 있던 테이블에 새 키만 들어가는 첫 MERGE는 `append`로 남을 수 있습니다. 다시 쓸 기존 파일이 없기 때문입니다.

### 어느 곳부터 볼까 — 워크시트 [E]

| 관찰 | 먼저 확인할 것 |
|---|---|
| Bronze에는 새 변경이 있는데 Silver에 없음 | 그 뒤에 `pipeline.py`가 돌았는지. 실습 5·6이나 `lab.sh check`의 insert·update 수가 0보다 큽니다. |
| Silver에 같은 키가 두 행 이상 | `lab.sh check`의 `keys_with_more_than_one_row`. `MODELS`의 업무 키가 정말 한 행을 가리키는지 봅니다. |
| Silver 값이 Bronze 최신 버전과 다름 | 그 키의 `version_rank` 1과 Silver의 `source_lsn`·`kafka_offset`. MERGE 뒤에 들어온 변경인지 봅니다. |
| 삭제한 키가 Silver에서 사라짐 | 이 코드는 행을 지우지 않습니다. `is_deleted`가 true인지 봅니다. |
| 삭제 행의 업무 컬럼이 비어 있음 | 원천 테이블이 `REPLICA IDENTITY FULL`인지(2회차). 아니면 `before`에 PK만 옵니다. |
| Silver 컬럼이 전부 NULL | `MODELS`의 컬럼 이름이 원문 JSON 필드 이름과 같은지, 원문 값 모양이 그 타입으로 바뀌는지 봅니다. |
| 새 변경 없이 MERGE했는데 snapshot이 늘어남 | 정상입니다. `deleted_records` = `added_records`이고 행 수와 값이 그대로인지 봅니다. |

오늘 본 조회는 공통 예제 세 테이블과 몇 개 키에 대한 관찰입니다. 모든 입력에서 키당 한 행이 보장된다는 증명으로 넓혀 해석하지 않습니다.

## Explorer `4회차 · …` 예제

Explorer의 **SQL** 탭에서 **4회차** 버튼을 누르면 아래 8개가 수업 순서대로 있습니다. 4번(가상 입력)을 빼면 모두 Bronze·Silver 테이블과 Silver의 Iceberg 메타데이터 테이블만 조회합니다.

| 순서 | 예제 | 보는 것 |
|---|---|---|
| 1 | `4회차 · Bronze 이력과 Silver 현재 상태 · 테이블별 행 수와 키 수` | 세 테이블의 Bronze 이벤트 수·키 수, Silver 행 수·삭제 표시 행 수 |
| 2 | `4회차 · 철회 사례 한 키 · Bronze 버전 셋과 Silver 한 행` | `s01-demo-d-r1`의 Bronze c·u·d와 순위, Silver 한 행 |
| 3 | `4회차 · 키별 최신 버전 고르기 · LSN 다음 offset` | 모든 환불 이벤트의 키별 순위. 1위가 MERGE 입력 |
| 4 | `4회차 · 재전달 가상 입력 · offset 순서와 LSN 순서` | SQL 안의 가상 입력으로 offset만 볼 때와 LSN을 먼저 볼 때의 1위 비교 |
| 5 | `4회차 · MERGE 미리보기 · 키별 insert·update·unchanged` | 다음 MERGE가 환불 키마다 할 일(SELECT로만 계산) |
| 6 | `4회차 · Silver 점검 · 키당 한 행과 다음 MERGE가 바꿀 키` | 세 테이블의 Silver 행 수·키 수, 다음 MERGE의 insert·update 수 |
| 7 | `4회차 · Silver MERGE commit 이력 · 다시 돌려도 행은 그대로` | 세 Silver 테이블의 snapshot: operation, 추가·삭제 행과 파일 수 |
| 8 | `4회차 · demo.sh 사례 · s04- 키의 버전과 Silver 행` | `demo.sh`가 만든 `s04-` 키의 Bronze 버전과 Silver 행 |

## 내 도메인 Silver 만들기

오늘부터 내 도메인 테이블로 같은 일을 합니다. 공통 `refresh()`는 `MODELS`에 항목을 추가하면 새 테이블에도 같은 DDL·최신 버전 선택·MERGE를 만들어 줍니다. 예시는 [`examples/personal-domain/`](../../examples/personal-domain/README.md)의 상품 `products`·가격 `price_offers`입니다.

**전제:** 내 테이블의 Bronze(`lake.bronze.<테이블>`)에 c·u·d가 들어와 있어야 합니다. Silver는 Bronze만 읽습니다. 아직이면 [개인 도메인 연결 예시](../../examples/personal-domain/README.md)의 적용 순서 1\~3, 6번(원천 DDL·Debezium 포함 테이블·토픽·Flink Bronze)을 먼저 합니다. `MODELS`에 넣은 테이블의 Bronze가 없으면 `refresh()`가 그 테이블에서 실패하고, 마지막에 `refresh()`를 돌리는 `bootstrap.sh`도 함께 실패합니다. 공통 파일은 개인 브랜치나 복사본에서 고칩니다.

1. **한 행의 의미와 업무 키를 정합니다.** Silver 한 행이 무엇인지 한 문장으로 적고, 그 행을 가리키는 키 컬럼 하나를 고릅니다. `MODELS`는 키 컬럼을 하나만 받습니다(`PARTITION BY <키>`, `ON t.<키>=s.<키>`). 복합 키라면 원천에 단일 키 컬럼을 두는 쪽이 간단합니다.
2. **`MODELS`에 항목을 넣습니다.** [`04-silver-models.py`](../../examples/personal-domain/04-silver-models.py)의 항목처럼 `"<테이블>": ("<키>", {"<키>": "STRING", ...})` 모양으로 `scripts/pipeline.py`의 `MODELS` 딕셔너리 안에 추가합니다. 기존 세 항목은 지우지 않습니다. 파일 자체는 실행하지 않습니다.

   ```python
   "price_offers": ("offer_id", {"offer_id": "STRING", "product_id": "STRING", "seller_id": "STRING", "price": "BIGINT", "status": "STRING"}),
   ```

3. **컬럼 이름과 타입을 Bronze 원문으로 확인합니다.** 키는 원문 JSON의 필드 이름(= 원천 컬럼 이름)과 같아야 합니다. 값의 모양도 봅니다. 공통 예제처럼 금액은 `bigint`, 시각은 `timestamptz`(원문에 ISO 문자열)이면 `CAST`가 그대로 됩니다. `numeric`, `date`, 시간대 없는 `timestamp`는 이 커넥터 설정에서 문자열 날짜·숫자가 아닌 모양(인코딩된 값, 일수·밀리초 숫자)으로 올 수 있어 `CAST` 결과가 NULL이 될 수 있습니다.

   ```sql
   SELECT kafka_offset, get_json_object(payload,'$.op') op, get_json_object(payload,'$.after') after_row,
          get_json_object(payload,'$.before') before_row
   FROM lake.bronze.<테이블> ORDER BY kafka_offset DESC LIMIT 5;
   ```

4. **Silver를 만듭니다.** 기대한 Bronze 이벤트가 commit된 뒤에 실행합니다.

   ```bash
   ./scripts/lab.sh exec -T runner python scripts/pipeline.py --silver-only
   ```

5. **맞는지 확인합니다.** `lab.sh check`·`plan`·`snapshots`는 `MODELS`를 읽으므로 내 테이블도 그대로 보입니다.

   ```bash
   ./labs/session04/lab.sh check                 # 내 테이블의 keys_with_more_than_one_row = 0, next_merge가 모두 unchanged
   ./labs/session04/lab.sh plan <테이블>          # 새 변경을 넣은 뒤: 그 키가 insert 또는 update
   ./labs/session04/lab.sh snapshots <테이블>
   ```

   ```sql
   -- 키당 한 행: 0행이어야 합니다.
   SELECT <키>, count(*) FROM lake.silver.<테이블> GROUP BY <키> HAVING count(*) <> 1;
   -- 한 키의 Bronze 이력과 Silver 현재 상태
   SELECT kafka_offset, get_json_object(payload,'$.op') op, CAST(get_json_object(payload,'$.source.lsn') AS BIGINT) source_lsn, payload
   FROM lake.bronze.<테이블>
   WHERE coalesce(get_json_object(payload,'$.after.<키>'), get_json_object(payload,'$.before.<키>')) = '<키 값>'
   ORDER BY kafka_offset;
   SELECT * FROM lake.silver.<테이블> WHERE <키> = '<키 값>';
   -- 타입 변환 확인: Bronze에 값이 있는데 Silver에서 NULL인 행 수
   SELECT count(*) FROM lake.silver.<테이블> WHERE <컬럼> IS NULL;
   ```

6. **변경 사례마다 기대값과 대조합니다.** 3회차에 적은 신규·수정·삭제 사례를 하나씩 원천에 넣고, 그때마다 Bronze → `pipeline.py --silver-only` → 위 확인을 반복합니다. 설계서의 "검증 시나리오" 표에 기대한 Silver 행(값, `is_deleted`)과 실제 결과를 적습니다.
   - 신규: Silver에 한 행, `is_deleted=false`
   - 수정: 같은 키 한 행, 값이 바뀌고 `source_lsn`이 커짐
   - 삭제: 같은 키 한 행이 남고 `is_deleted=true`, 값은 삭제 직전 값
   - 새 변경 없이 한 번 더 MERGE: 행 수와 값이 그대로

- 공통 `MODELS`와 `refresh()`의 LSN·offset 규칙은 원천 DB 하나, 토픽마다 파티션 하나라는 전제 위에 있습니다. 내 도메인에서 이 전제가 바뀌면 최신 판단 기준부터 다시 정합니다.
- dbt(`sources.yml`과 Gold 모델) 연결은 5회차에 합니다. `--silver-only`는 dbt를 건너뛰므로 오늘 단계에서 공통 Gold 테스트에 영향을 주지 않습니다.
- 파일 제출은 없습니다. 진행 공유 형식과 기한은 Discord 공지를 따릅니다.

## 수업 후 복습

각자의 Docker 환경에서 오늘 본 Silver 갱신을 직접 확인합니다. 환경 요건은 [저장소 README](../../README.md#개인-환경에서-실행하기)를 봅니다.

```bash
git pull --ff-only
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build    # 이미 준비한 환경은 --no-build
./labs/session01/demo.sh          # 1회차 세 사례가 없을 때만 새로 만듭니다
```

1. [Explorer 안내](../../tools/explorer/README.md)에 따라 Explorer를 켭니다. 워크시트 [B]의 세 예측을 먼저 적습니다.
2. 지금 Silver가 Bronze를 따라와 있는지 봅니다.

   ```bash
   ./labs/session04/lab.sh check                 # 테이블마다 Silver 행 수, 키당 두 행 이상인 키, 다음 MERGE의 insert·update 수
   ./labs/session04/lab.sh plan refunds          # 다음 MERGE가 환불 키마다 할 일. MERGE는 하지 않습니다
   ```

3. 철회 사례 한 키의 Bronze 버전과 Silver 행을 나란히 봅니다. 예측 1을 확인합니다.

   ```bash
   ./labs/session04/lab.sh s01-demo-d versions
   ```

4. 새 키의 환불을 세 번 바꾸고 Silver MERGE를 두 번 돌립니다. 실행마다 새 키를 쓰므로 여러 번 실행해도 됩니다.

   ```bash
   ./labs/session04/demo.sh                      # 키를 직접 정하려면 ./labs/session04/demo.sh s04-my-run-1
   ```

   출력의 2/5에서 MERGE 전(Bronze 세 버전, Silver 행 없음), 3/5에서 첫 MERGE 뒤(`silver_has_latest: true`), 5/5에서 두 번째 MERGE 뒤의 `check`(모두 `unchanged`)와 `snapshots`(맨 위가 `overwrite`, `deleted_records` = `added_records`)를 봅니다. 예측 3의 답입니다.
5. Explorer에서 `4회차 · …` 예제를 차례로 실행하고, 워크시트 [D]의 관찰 포인트와 대조합니다. 4번 가상 입력 예제로 예측 2를 확인합니다.
6. 내 도메인 테이블 하나를 위 "내 도메인 Silver 만들기" 순서로 Silver까지 연결합니다. 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.

`lab.sh`는 조회만 합니다. Bronze·Silver를 SELECT로만 읽고, `plan`도 MERGE를 하지 않고 계산만 합니다. 데이터를 바꾸는 것은 `demo.sh`뿐이며, 새 `s04-` 키의 주문·결제를 넣고 그 키의 환불을 넣고 두 번 고친 뒤, 공통 Silver 갱신(`pipeline.py --silver-only`)을 두 번 실행합니다. 이 갱신은 Bronze 전체를 읽으므로 그때까지 들어온 다른 키의 변경도 Silver에 함께 반영됩니다. 다른 키의 원천 행은 바꾸지 않고, dbt(Gold)는 실행하지 않습니다.

끝나면 `./scripts/stop.sh`로 데이터를 유지한 채 중지합니다.

## 다음 회차 예고

5회차는 dbt로 Gold를 만듭니다. 오늘 만든 Silver 현재 상태를 dbt source로 읽어 분석 모델(주문별·일별 정산 같은 지표)을 만들고, 키 유일성·참조·금액 규칙을 데이터 테스트로 고정합니다. 삭제 표시(`is_deleted`)를 Gold에서 어떻게 거를지도 정합니다. 공통 예제의 dbt 프로젝트는 [`dbt/`](../../dbt/)에 있습니다. 내 도메인 Silver 테이블 하나 이상을 만들어 두고 옵니다.

## 참고 문서

- [Iceberg 1.10 — Spark Writes: MERGE INTO](https://iceberg.apache.org/docs/1.10.0/spark-writes/#merge-into): MERGE 문법과 matched·not matched 분기
- [Iceberg 1.10 — Table Configuration: Write properties](https://iceberg.apache.org/docs/1.10.0/configuration/#write-properties): `write.merge.mode`(기본 copy-on-write)
- [Iceberg 1.10 — Spark Queries: Inspecting tables](https://iceberg.apache.org/docs/1.10.0/spark-queries/#inspecting-tables): `snapshots`의 `operation`·`summary`
- [Spark 3.5 — Window Functions](https://spark.apache.org/docs/3.5.6/sql-ref-syntax-qry-select-window.html): `row_number() OVER (PARTITION BY … ORDER BY …)`
- [Spark 3.5 — JSON Functions](https://spark.apache.org/docs/3.5.6/sql-ref-functions-builtin.html#json-functions): `get_json_object`
- [Debezium 3.2 — PostgreSQL connector: Data change events](https://debezium.io/documentation/reference/3.2/connectors/postgresql.html#postgresql-events): `before`·`after`·`source.lsn`
- [Debezium 3.2 — PostgreSQL connector: Data type mappings](https://debezium.io/documentation/reference/3.2/connectors/postgresql.html#postgresql-data-types): 원천 타입이 JSON에 어떤 모양으로 오는지
- [Debezium FAQ — What happens when Debezium stops or crashes?](https://debezium.io/documentation/faq/#what_happens_when_debezium_stops_or_crashes): 커넥터가 다시 시작한 뒤 같은 이벤트가 다시 전달될 수 있는 이유

## 데이터 흐름

![데이터 흐름](../../docs/diagrams/01-data-flow.png)

그림 설명과 편집 원본은 [그림 안내](../../docs/diagrams/README.md)에 있습니다.
