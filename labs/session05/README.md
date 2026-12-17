# 5회차 — Silver 상태에서 Gold 지표로: dbt 모델과 데이터 테스트

**목표: Gold의 숫자 하나가 어떤 규칙으로 만들어졌고, 무엇이 그 숫자를 지켜 주는지 설명한다.** Silver 현재 상태(4회차)를 읽어 dbt가 Silver core와 Gold를 만드는 과정을 코드로 읽고, 결제·환불이 바뀔 때 Gold 금액이 언제 어떻게 바뀌는지, dbt 테스트가 무엇을 잡고 무엇을 놓치는지 Explorer로 대조합니다. 회차 말에는 내 도메인의 지표 하나를 정의하고 Gold 모델과 테스트 초안을 만듭니다.

## 수업 형식

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다. 1부 개념 → 휴식 → 2부 Explorer 대조 → 내 도메인 Gold 만들기 → 예측·질의 순서로 진행합니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 학생은 결과를 보기 전에 먼저 예측하고, 화면의 실제 결과와 대조합니다. 오늘 예측 칸은 워크시트 [B]의 세 곳입니다.
- 수업 중에는 Docker를 띄우지 않고 파일도 제출하지 않습니다. 관찰 메모는 선택입니다.
- 오늘은 강사가 새 주문 한 건(결제 100,000원, 부분 환불 두 건)을 넣고 Silver 갱신과 dbt 실행을 나눠서 돌립니다. [`demo.sh`](demo.sh)와 같은 순서입니다. 1회차의 세 사례(`s01-demo-c`·`s01-demo-u`·`s01-demo-d`)는 바꾸지 않고 읽기만 합니다.

## 수업 전 준비

1. 저장소 폴더에서 최신 자료를 받습니다.

   ```bash
   git pull --ff-only
   ```

2. [`sql/student-worksheet.sql`](sql/student-worksheet.sql)을 편집기에 열어 둡니다. 수업 중에는 이 파일 하나만 씁니다. [D]만 Spark SQL이므로 파일 전체를 한 번에 실행하지 않습니다.
3. [`dbt/models/gold/mart_order_settlement.sql`](../../dbt/models/gold/mart_order_settlement.sql)을 한 번 읽어 옵니다. 20줄이 안 됩니다. 오늘 대부분의 질문이 이 파일에서 나옵니다.
4. 3회차에 정리한 [개인 프로젝트 설계서](../../docs/project-template.md)의 "최종 지표의 정의와 집계 기준 시각" 칸을 가지고 옵니다. 회차 말에 이 지표를 Gold 모델로 옮깁니다.

## 1부 · 개념

### 오늘 보는 구간

4회차에는 Bronze의 c·u·d 원문에서 키별 현재 상태를 골라 Silver에 MERGE했습니다. 오늘은 그다음, Silver 현재 상태 → Silver core → Gold 구간입니다.

| 층 | 테이블 | 누가 만드나 | 한 행 |
|---|---|---|---|
| Bronze | `lake.bronze.orders`·`payments`·`refunds` | Flink(3회차) | 변경 이벤트 한 건 |
| Silver 현재 상태 | `lake.silver.orders`·`payments`·`refunds` | [`scripts/pipeline.py`](../../scripts/pipeline.py)의 Spark SQL MERGE(4회차) | 원천 키 하나의 현재 상태. 삭제된 키도 `is_deleted = true`로 남음 |
| Silver core | `lake.silver.dim_order`·`fct_payment`·`fct_refund` | dbt 모델 [`dbt/models/silver/`](../../dbt/models/silver/) | 삭제되지 않은 주문·결제·환불 한 건. 공통 키와 주문일을 붙임 |
| Gold | `lake.gold.mart_order_settlement`·`mart_daily_settlement` | dbt 모델 [`dbt/models/gold/`](../../dbt/models/gold/) | 주문 한 건, 주문일 하루. 결제액·환불액·순결제액 |

`pipeline.py`는 Silver 현재 상태를 갱신한 뒤 `dbt build`를 부릅니다. 계산과 Iceberg 쓰기는 모두 Spark Thrift Server가 하고, dbt는 SQL을 만들어 순서대로 보내고 결과를 검사합니다.

### Silver와 Gold는 무엇이 다른가

| | Silver 현재 상태 | Gold |
|---|---|---|
| 답하는 질문 | "환불 `s01-demo-d-r1`은 지금 어떤 상태인가?" | "주문 `s01-demo-d-o1`의 순결제액은 얼마인가?" |
| 정본의 대상 | 엔티티 상태(원천 테이블 구조 그대로) | 비즈니스 지표(정의한 규칙의 결과) |
| 삭제 | 행을 남기고 `is_deleted = true` | 삭제된 행은 계산에 넣지 않음 |
| 단위 | 원천 키 하나 | 소비자가 보는 단위(주문, 주문일) |
| 규칙 | 같은 키의 최신 버전 고르기(LSN·offset) | 무엇을 더하고 빼는지, 어떤 상태만 세는지, 어느 날짜에 넣는지 |

Silver core는 그 사이에 있습니다. 삭제를 빼고, 환불에 주문 키를 붙이고, 주문일을 서울 기준으로 한 번 정해 둡니다. 여러 Gold 마트가 같은 기준을 쓰게 하려는 층입니다. 지표 규칙(어떤 상태를 세는지, 무엇을 빼는지)은 Gold에 둡니다.

### dbt 프로젝트 한눈에

| 파일 | 하는 일 |
|---|---|
| [`dbt/dbt_project.yml`](../../dbt/dbt_project.yml) | 모든 모델 `+materialized: table`, `+file_format: iceberg`. `models/silver/`는 `+schema: silver`, `models/gold/`는 `+schema: gold` |
| [`dbt/profiles.yml`](../../dbt/profiles.yml) | Spark Thrift Server(`spark:10000`)에 붙는 접속 정보. 기본 스키마 `gold` |
| [`dbt/macros/generate_schema_name.sql`](../../dbt/macros/generate_schema_name.sql) | 지정한 스키마 이름을 그대로 씀. 이 매크로가 없으면 dbt는 `gold_silver`처럼 기본 스키마를 앞에 붙임 |
| [`dbt/models/sources.yml`](../../dbt/models/sources.yml) | dbt가 만들지 않는 입력 세 개(Silver 현재 상태)를 `source('silver', ...)`로 선언 |
| `dbt/models/silver/*.sql`, `dbt/models/gold/*.sql` | 모델 하나 = SELECT 하나. CREATE 문은 쓰지 않음 |
| [`_silver__models.yml`](../../dbt/models/silver/_silver__models.yml), [`_gold__models.yml`](../../dbt/models/gold/_gold__models.yml) | 모델·컬럼 설명, 컬럼별 테스트, 계약(`contract: {enforced: true}`) |
| [`dbt/tests/settlement_balance.sql`](../../dbt/tests/settlement_balance.sql) | 규칙을 어긴 행을 찾는 SELECT 하나(단일 테스트) |

모델 yml의 `contract: {enforced: true}`와 `data_type`은 "이 모델은 이 이름·타입의 컬럼을 낸다"는 약속입니다. 6회차에서 다룹니다. 오늘은 SQL과 테스트만 봅니다.

### source와 ref — 실행 순서는 dbt가 정한다

모델 SQL에는 테이블 이름 대신 두 함수를 씁니다.

- `{{ source('silver','refunds') }}`: dbt 밖에서 만든 입력입니다. 컴파일하면 `silver.refunds`가 되고, Spark 기본 카탈로그가 `lake`라서 `lake.silver.refunds`를 읽습니다.
- `{{ ref('fct_payment') }}`: 같은 프로젝트의 다른 모델입니다. 컴파일하면 그 모델이 만든 테이블 이름(`silver.fct_payment`)이 됩니다.

dbt는 이 두 함수를 읽어 의존 관계(DAG)를 만들고 그 순서대로 실행합니다.

```text
silver.orders   (source) --> dim_order   --+
silver.payments (source) --> fct_payment --+--> mart_order_settlement --> mart_daily_settlement
silver.refunds  (source) --> fct_refund  --+
                             fct_payment --> fct_refund   (order_id, payment_status)
```

- `fct_refund`는 `ref('fct_payment')`를 조인해 환불에 주문 키(`order_id`)와 결제 상태(`payment_status`)를 붙입니다. 그래서 `fct_payment`가 먼저 실행됩니다.
- 테이블 이름을 문자열로 직접 쓰면 쿼리는 돌아가도 dbt가 의존 관계를 모릅니다. 순서가 어긋나거나 계보(lineage)에서 빠집니다.
- 실제로 Spark에 보낸 SQL은 `./labs/session05/lab.sh compiled mart_order_settlement`로 봅니다. `ref`·`source` 자리가 `silver.fct_payment` 같은 이름으로 바뀌어 있습니다.

### materialization — table은 매번 전체를 새로 만든다

이 프로젝트의 모든 모델은 `table`입니다. dbt를 실행할 때마다 모델의 SELECT 결과로 Iceberg 테이블 전체를 다시 만듭니다.

- 입력(Silver 현재 상태)이 같으면 몇 번을 다시 실행해도 같은 숫자가 나옵니다. 정정·삭제가 Gold에 반영되는 것도 "다시 계산"이기 때문입니다.
- 실행할 때마다 Gold 테이블에 새 snapshot이 하나 생깁니다. 이전 snapshot을 이어 붙이는 것이 아니라 테이블 내용을 통째로 바꾸므로 `parent_id`가 비어 있습니다. Explorer `5회차 · Gold 빌드 이력 · dbt 실행마다 새 snapshot`에서 봅니다.
- `mart_built_at`은 `current_timestamp()`라서 숫자가 같아도 실행마다 바뀝니다. "Gold가 언제 만들어졌나"를 보는 컬럼입니다.
- 데이터가 커지면 매번 전체를 다시 쓰는 비용이 커집니다. 바뀐 부분만 반영하는 증분 모델은 6회차에서 다룹니다.

### 지표 정의를 한 곳에 — Gold는 비즈니스 지표 SSOT

같은 "순결제액"을 대시보드마다 따로 계산하면 조건 하나만 달라도 숫자가 갈립니다. 이 저장소는 지표의 정의를 Gold 모델 SQL 한 곳에 두고, 모두 그 테이블을 읽게 합니다.

| 지표 | 정의 (`mart_order_settlement.sql`) | 넣지 않는 것 |
|---|---|---|
| `paid` | 주문의 성공 결제(`status='success'`) 합 | 실패한 결제, 삭제된 결제(Silver core에서 이미 빠짐) |
| `refunded` | 성공 환불 합. 그 환불의 결제도 성공이어야 함(`payment_status='success'`) | 철회(삭제)된 환불, 실패한 결제에 붙은 환불 |
| `net_paid` | `paid - refunded` | 회계 매출이 아닙니다. 수수료·세금·정산 시점을 다루지 않습니다. |
| `order_date` | 주문 시각의 Asia/Seoul 날짜(`dim_order`에서 한 번 정함) | 결제일·환불일 기준 집계 |

- 결제가 없는 주문도 Gold에 한 행이 있습니다(`dim_order`에서 출발하는 LEFT JOIN, 금액은 0).
- 규칙이 바뀌면(예: 부분 취소 상태를 새로 셈) 이 파일 한 곳을 고치고 테스트와 함께 리뷰합니다. 소비자 쪽 SQL은 바꾸지 않습니다.
- `mart_daily_settlement`는 같은 규칙을 다시 쓰지 않고 `ref('mart_order_settlement')`를 주문일로 묶기만 합니다. 그래서 일별 합계와 주문별 합계가 어긋나지 않습니다.

### 집계한 뒤에 조인한다 — fan-out

주문 하나에 결제 1건, 부분 환불 2건이 있다고 합시다. 주문·결제·환불을 먼저 조인하면 결제 행이 환불 수만큼 복제됩니다.

```text
order o1 - payment p1 100,000 - refund r1 20,000
order o1 - payment p1 100,000 - refund r2 10,000
sum(payment amount) = 200,000
```

먼저 조인한 뒤 결제 금액을 더하면 결제 100,000원이 두 번 더해집니다.

`mart_order_settlement.sql`은 결제와 환불을 각각 주문 단위로 먼저 합친 뒤(`payments`, `refunds` CTE) `dim_order`에 붙입니다. 한 주문에 한 행씩만 붙으니 복제가 없습니다. Explorer `5회차 · 조인 전에 묶기 · 먼저 조인하면 결제액이 부풂`에서 두 방식을 나란히 봅니다.

### 삭제·정정이 Gold 금액에 닿는 길

1회차 철회 사례(`s01-demo-d`)를 층마다 따라가면 이렇습니다.

| 층 | 환불 `s01-demo-d-r1` | 주문 `s01-demo-d-o1` |
|---|---|---|
| Bronze | c(20,000) → u(30,000) → d, 세 행 모두 남음 | |
| Silver 현재 상태 | 한 행, `amount = 30000`, `is_deleted = true` | |
| Silver core `fct_refund` | 없음(`where not is_deleted`) | |
| Gold | | `paid = 100000`, `refunded = 0`, `net_paid = 100000` |

- 정정(u)은 Silver 현재 상태의 금액을 바꾸고, dbt가 다시 실행될 때 Gold 금액이 따라 바뀝니다(정정 사례 70,000원).
- 삭제(d)는 Silver에서 행을 지우지 않고 표시만 하고, Silver core가 그 표시를 보고 뺍니다. 그래서 Silver에서는 "철회됐다"는 사실을, Gold에서는 "철회 뒤의 금액"을 봅니다.
- Gold가 바뀌는 시점은 원천 변경 시점이 아니라 **Silver 갱신 다음의 dbt 실행 시점**입니다. 공통 환경은 Airflow를 켜면 30분마다 둘을 이어서 돌립니다. 그 사이의 Gold는 마지막 dbt 실행 시점의 Silver를 보여 줍니다.
- 지나간 날짜의 주문을 정정하면 그 날짜의 일별 금액이 바뀝니다. 이미 보고한 숫자가 바뀌는 이 문제(소급 정정)는 6회차에서 다룹니다.

### dbt test — 스키마 테스트와 단일 테스트

dbt 테스트는 모두 "규칙을 어긴 행을 찾는 SELECT"입니다. 결과가 0행이면 통과, 한 행이라도 나오면 실패입니다.

| 종류 | 어디에 쓰나 | 이 저장소 |
|---|---|---|
| 스키마 테스트(generic) | 모델 yml의 컬럼 아래 `tests:` | `unique`, `not_null`, `relationships` — Silver core 9개, Gold 5개 |
| 단일 테스트(singular) | `dbt/tests/*.sql`에 SELECT 하나 | `settlement_balance` 1개 |

- `unique`·`not_null`: Gold 한 행 = 주문 한 건이라는 단위를 지킵니다. 키가 중복되면 위의 fan-out처럼 합계가 부풉니다.
- `relationships`: `fct_payment.order_id`가 `dim_order`에 있는지, `fct_refund.payment_id`가 `fct_payment`에 있는지 봅니다. 부모 없는 결제·환불은 Gold 어느 주문에도 붙지 않아 금액에서 조용히 빠집니다.
- [`settlement_balance`](../../dbt/tests/settlement_balance.sql): `net_paid`가 `paid - refunded`와 다르거나 `paid`·`refunded`가 음수인 주문을 찾습니다.
- 모두 합쳐 테스트 15개, 모델 5개입니다. `dbt build`가 성공하면 마지막 줄에 `PASS=20`이 나옵니다.

### dbt build의 순서와 실패했을 때

`dbt build`는 모델을 다 만든 뒤 테스트를 몰아서 돌리지 않습니다. DAG 순서대로 가면서, **모델의 테스트를 그 모델을 `ref`로 읽는 하류 모델보다 먼저** 돌립니다. 아래는 이 저장소에서 실제로 찍힌 순서입니다.

```text
 1 of 20  silver.dim_order 만들기
 2 of 20  silver.fct_payment 만들기
 3~8      dim_order 테스트 3개, fct_payment 테스트 3개(relationships → dim_order 포함)
 9 of 20  silver.fct_refund 만들기       ← fct_payment를 ref로 읽으므로 fct_payment 테스트 뒤
10~12     fct_refund 테스트 3개
13 of 20  gold.mart_order_settlement 만들기
14~17     테스트 4개(settlement_balance 포함)
18 of 20  gold.mart_daily_settlement 만들기
19~20     테스트 2개
```

예를 들어 `fct_refund`의 `relationships` 테스트(11번)가 실패하면 그 하류인 두 Gold 모델과 그 테스트(13\~20번)가 모두 SKIP됩니다. 마지막 줄은 `Done. PASS=11 WARN=0 ERROR=1 SKIP=8 ...`처럼 나옵니다.

- 테스트가 실패한 모델의 **하류 모델은 SKIP**되어 다시 만들어지지 않습니다. 하류 Gold는 이전 실행의 내용을 그대로 갖고 있습니다.
- 테스트는 테이블을 만든 **뒤에** 돕니다. 실패한 모델 자신은 이미 새 내용으로 바뀌어 있습니다. 그래서 실패하면 "어느 테이블이 새 내용이고 어느 테이블이 예전 내용인지"가 섞입니다. 실패를 알리고 고친 뒤 다시 build하는 운영은 8회차에서 다룹니다.
- `dbt run`은 모델만, `dbt test`는 테스트만 실행합니다. `./labs/session05/lab.sh test`는 모델을 다시 만들지 않고 현재 테이블에 테스트만 다시 돌립니다.

### 실패 출력 읽는 법

`./labs/session05/lab.sh rule`은 `dbt/tests`에 없는 규칙 하나([`rules/net_paid_not_negative.sql`](rules/net_paid_not_negative.sql), 순결제액이 음수인 주문)를 임시 복사본 프로젝트에 더해 테스트합니다. 실패하면 이런 모양입니다.

```text
1 of 1 START test net_paid_not_negative ........................................ [RUN]
1 of 1 FAIL 1 net_paid_not_negative ............................................ [FAIL 1 in 0.07s]

Completed with 1 error, 0 partial successes, and 0 warnings:

[ERROR]: in test net_paid_not_negative (tests/net_paid_not_negative.sql)
  Got 1 result, configured to fail if != 0

  compiled code at target/compiled/cdc_study/tests/net_paid_not_negative.sql

Done. PASS=0 WARN=0 ERROR=1 SKIP=0 NO-OP=0 REUSED=0 TOTAL=1
```

1. `FAIL 1`의 숫자는 규칙을 어긴 **행 수**입니다(여기서는 주문 1건).
2. `[ERROR]: in test ...` 줄에서 테스트 이름과 파일을 봅니다. 스키마 테스트라면 `unique_mart_order_settlement_order_id`처럼 테스트·모델·컬럼 이름이 이어 붙어 있습니다.
3. 그 테스트의 SELECT를 Explorer에서 그대로 실행해 어긴 행을 찾습니다. 단일 테스트는 파일의 SQL에서 `{{ ref('...') }}`를 `lake.gold.<모델>`로 바꾸면 됩니다. Explorer `5회차 · 테스트 규칙을 SQL로 · 0행이면 통과`가 테스트 규칙 몇 개를 이렇게 조회합니다.
4. 행을 찾았으면 원인이 원천 데이터인지(잘못 입력된 정정), Silver 갱신인지, 모델 규칙인지 나눕니다. 테스트를 통과시키려고 규칙을 지우지 않습니다.

이 버전(dbt 1.12)은 테스트 실패도 마지막 요약에서 `ERROR=1`로 셉니다. 그래서 요약 줄만 보지 말고 테스트 줄의 상태를 봅니다. `FAIL 1`은 SQL은 실행됐고 어긴 행이 1행 나온 것이고, 테스트 줄이 `ERROR`이면 SQL 자체가 실행되지 못한 것(컬럼 이름 오타, Spark 연결 실패 등)입니다. `lab.sh rule`은 임시 복사본에서 돌기 때문에 `compiled code at ...` 경로는 실행이 끝나면 사라집니다. 규칙 SQL은 [`rules/net_paid_not_negative.sql`](rules/net_paid_not_negative.sql)에서 봅니다.

### 테스트가 지켜 주지 않는 것

테스트 통과는 "정의한 규칙을 어긴 행이 0행"이라는 뜻입니다. 정의하지 않은 규칙은 검사하지 않습니다.

- 오늘의 시연처럼 환불을 결제보다 크게 잘못 정정해도 `settlement_balance`는 통과합니다. `net_paid = paid - refunded`는 맞고, `paid`와 `refunded`는 각각 음수가 아니기 때문입니다. `net_paid`가 음수가 되는 것을 막고 싶다면 그 규칙을 테스트로 더해야 합니다.
- 테스트는 Gold가 **최신인지**는 보지 않습니다. dbt를 실행하지 않은 동안 Silver가 바뀌어도 Gold 테스트는 그대로 통과합니다. 신선도는 층별 commit 시각으로 따로 봅니다.
- 규칙을 더할 때는 업무 담당자와 정의를 먼저 맞춥니다. 환불이 결제보다 큰 것이 입력 실수인지, 실제로 있을 수 있는 일(예: 배송비 별도 환불)인지에 따라 규칙과 실패 시 대응이 달라집니다.

## 2부 · Explorer 대조

조회마다 **예측 → 실행 → 대조** 순서로 진행합니다. 예측은 워크시트 [B]의 세 칸에 적습니다. Explorer의 시각은 UTC입니다(한국 시각 = UTC + 9시간).

### 층마다 몇 행이 있나

1. `5회차 · 층별 행 수 · Silver 현재 상태·Silver core·Gold`를 실행합니다. Silver 현재 상태의 `refunds`에는 삭제된 행(`deleted_rows`)이 남아 있고, Silver core의 `fct_refund`는 그만큼 적습니다.
2. `5회차 · 층별 마지막 갱신 · Bronze·Silver·Gold commit 시각`으로 층마다 마지막 commit 시각을 봅니다. Bronze는 Flink가 계속 commit하고, Silver와 Gold는 마지막으로 갱신을 실행한 시각에 멈춰 있습니다.
3. `5회차 · 철회·정정 사례 추적 · Silver 현재 상태 → Silver core → Gold`로 1회차 세 사례를 층마다 대조합니다. 철회 사례의 `core_amount`가 비어 있고 `refunded`가 0인 것을 확인합니다.

### Silver만 갱신하면 — 예측 1

먼저 예측합니다. 새 주문이 Silver 현재 상태까지 들어왔는데 dbt는 아직 실행하지 않았다면, Gold에 그 주문이 보일까요?

1. 강사가 새 키(`s05-…`)로 주문·결제 100,000원과 부분 환불 두 건(20,000원·10,000원)을 넣고, Bronze에 보인 뒤 Silver만 갱신합니다(`pipeline.py --silver-only`).
2. `5회차 · Gold 다시 계산 · Silver 현재 상태로 대조`를 실행합니다. Silver 현재 상태에 같은 규칙을 적용한 값(`expected_net_paid`)과 Gold(`gold_net_paid`)를 나란히 놓습니다. 새 주문은 `result`가 `Gold에 없음`입니다.
3. 강사가 `dbt build`를 실행합니다. 같은 예제를 다시 실행하면 모든 행이 `같음`이 됩니다. 새 주문의 순결제액은 70,000원입니다.
4. `5회차 · Gold 빌드 이력 · dbt 실행마다 새 snapshot`에서 방금 생긴 snapshot과 `total_records`를 봅니다.

### 조인 순서 — 예측 2

먼저 예측합니다. 결제 1건 100,000원에 부분 환불 2건이 붙은 주문을 주문·결제·환불 순으로 먼저 조인한 뒤 결제 금액을 더하면 `paid`는 얼마일까요?

1. `5회차 · 조인 전에 묶기 · 먼저 조인하면 결제액이 부풂`을 실행합니다. 새 주문은 `joined_rows`가 2, `joined_paid`가 200,000원이고, `gold_paid`는 100,000원입니다.
2. `5회차 · 일별 마트 · 주문 마트 합계와 대조`로 일별 마트가 주문 마트를 다시 묶은 값과 같은지 봅니다(`same`).

### 테스트는 통과하는데 숫자가 이상하면 — 예측 3

먼저 예측합니다. 두 번째 환불을 90,000원으로 잘못 정정해 환불 합(110,000원)이 결제(100,000원)보다 커졌습니다. Silver 갱신 뒤 `dbt build`를 하면 테스트가 실패할까요?

1. 강사가 정정을 넣고 Silver 갱신과 `dbt build`를 실행합니다. 결과는 `PASS=20`입니다.
2. `5회차 · 테스트 규칙을 SQL로 · 0행이면 통과`를 실행합니다. dbt 테스트 규칙들은 모두 0행이고, `dbt/tests`에 없는 `net_paid_not_negative`만 1행입니다.
3. 강사가 `lab.sh rule`로 그 규칙을 더해 테스트합니다. `FAIL 1`이 나옵니다. 위의 "실패 출력 읽는 법" 순서로 읽습니다.
4. 강사가 잘못된 정정을 되돌리는 정정(10,000원)을 넣고 다시 갱신합니다. `5회차 · 새 사례 · demo.sh가 만든 s05- 키`에서 Silver 현재 상태·Silver core·Gold의 금액이 70,000원으로 돌아온 것을 확인합니다.

되돌리는 방법은 원천 데이터를 다시 정정하는 것입니다. Gold 테이블을 직접 고치지 않습니다. 다음 dbt 실행이 Silver로 Gold를 다시 계산하면서 직접 고친 값을 덮어쓰기 때문입니다.

### 어느 층부터 볼까 — 워크시트 [E]

| 관찰 | 먼저 확인할 것 |
|---|---|
| Gold에 새 주문이 없음 | `5회차 · 층별 마지막 갱신`에서 Gold의 마지막 commit이 Silver보다 이른지. 그렇다면 dbt가 그 뒤 실행되지 않았습니다. |
| Silver 현재 상태에도 없음 | 4회차 Silver 갱신(`pipeline.py`)과 그 앞의 Bronze(3회차 `lab.sh` 도구) |
| Gold 금액이 Silver로 다시 계산한 값과 다름 | `5회차 · Gold 다시 계산`의 `다름`·`Gold에 없음` 행. Gold가 예전 Silver로 만들어졌거나 모델 규칙이 바뀌었습니다. |
| 금액이 정확히 몇 배로 부풂 | 집계하기 전에 1:N 조인을 했는지. Gold 키의 `unique` 테스트 결과 |
| `dbt build`에서 테스트 FAIL | 출력의 테스트 이름과 실패 행 수. 같은 규칙을 SELECT로 조회해 행을 찾습니다. |
| 일부 모델이 SKIP | 상류 모델의 테스트 실패. 하류 Gold는 예전 내용이고, 실패한 모델은 새 내용입니다. 원인을 고친 뒤 다시 build합니다. |
| 테스트는 모두 PASS인데 값이 이상함 | 그 이상함을 막는 규칙이 아직 없습니다. 규칙을 정의하고 단일 테스트로 더합니다. |

오늘 본 조회는 몇 개 사례에 대한 관찰입니다. 테스트 통과를 "Gold가 맞다"는 보증으로 넓혀 해석하지 않습니다.

## Explorer `5회차 · …` 예제

Explorer의 **SQL** 탭에서 **5회차** 버튼을 누르면 아래 9개가 수업 순서대로 있습니다. 모두 Silver·Gold 테이블과 Iceberg 메타데이터 테이블(`.snapshots`)만 조회합니다.

| 예제 | 보는 것 |
|---|---|
| `5회차 · 층별 행 수 · Silver 현재 상태·Silver core·Gold` | 테이블별 행 수와 Silver 현재 상태의 삭제 표시 행 수 |
| `5회차 · 층별 마지막 갱신 · Bronze·Silver·Gold commit 시각` | 테이블별 마지막 commit, 데이터가 바뀐 마지막 commit, snapshot 수 |
| `5회차 · 철회·정정 사례 추적 · Silver 현재 상태 → Silver core → Gold` | 1회차 세 사례 환불의 층별 금액과 삭제 표시, 주문의 순결제액 |
| `5회차 · Gold 다시 계산 · Silver 현재 상태로 대조` | Silver 현재 상태로 다시 계산한 순결제액과 Gold, `같음`·`다름`·`Gold에 없음` |
| `5회차 · Gold 빌드 이력 · dbt 실행마다 새 snapshot` | 주문 마트의 snapshot 시각·`operation`·행 수 |
| `5회차 · 조인 전에 묶기 · 먼저 조인하면 결제액이 부풂` | 먼저 조인한 행 수와 결제 합, Gold의 결제 합 |
| `5회차 · 일별 마트 · 주문 마트 합계와 대조` | 일별 마트와 주문 마트를 주문일로 다시 묶은 값 |
| `5회차 · 테스트 규칙을 SQL로 · 0행이면 통과` | dbt 테스트 규칙 다섯 개와 추가 규칙 하나를 어긴 행 수 |
| `5회차 · 새 사례 · demo.sh가 만든 s05- 키` | `demo.sh`가 만든 환불의 층별 금액과 주문의 순결제액 |

## 내 도메인 Gold 만들기

3회차에 확정한 원천 테이블과 4회차의 Silver 현재 상태 위에 지표 하나를 Gold로 만듭니다. 오늘은 초안까지 만들고, 연결 실행은 각자의 환경에서 합니다. 예시는 [`examples/personal-domain/05-dbt/`](../../examples/personal-domain/05-dbt/)(상품별 최저 판매가 `mart_product_lowest_price`)입니다.

1. **지표를 한 문장으로 정의합니다.** 누가 어떤 판단에 쓰는지, 무엇을 더하고 빼는지, 무엇이 아닌지를 적습니다(설계서 "최종 지표의 정의와 집계 기준 시각"). 공통 예제의 "순결제액 = 성공 결제 − 성공 환불, 회계 매출 아님"과 같은 형식입니다.
2. **Gold 한 행의 단위와 날짜를 정합니다.** 한 행이 무엇인지(상품 하나, 하루, 사용자 하나), 어느 시각을 어느 시간대로 날짜에 넣는지 적습니다. 여러 Gold가 같이 쓸 날짜 규칙이면 Silver core(dim)에 둡니다.
3. **셀 행과 뺄 행을 정합니다.** 삭제(`is_deleted`)는 Silver core에서 빼고, 상태 조건(예: 판매 중인 제안만)은 Gold에 둡니다. 예시의 `fct_price_offer`는 판매 중지 제안을 남기고 마트에서만 `status='active'`로 거릅니다.
4. **집계한 뒤에 조인합니다.** 1:N 관계가 있으면 N 쪽을 먼저 한 행 단위로 묶은 뒤 붙입니다.
5. **테스트를 함께 씁니다.** Gold 키에 `unique`·`not_null`, 자식 fact에 `relationships`, 상태 컬럼에 `accepted_values`를 붙이고, 지표 규칙 하나를 단일 테스트로 씁니다. 예시의 [`product_lowest_price_matches_source.sql`](../../examples/personal-domain/05-dbt/tests/product_lowest_price_matches_source.sql)은 Silver 현재 상태로 최저가를 따로 계산해 마트와 대조합니다. 오늘 본 `5회차 · Gold 다시 계산`과 같은 생각입니다.
6. **source와 ref로 연결합니다.** 새 Silver 현재 상태 테이블은 [`dbt/models/sources.yml`](../../dbt/models/sources.yml)의 `silver.tables`에 더하고(같은 이름의 source를 또 선언하지 않습니다), 모델끼리는 `ref`로만 이어 씁니다. 적용 순서는 [개인 도메인 예시 README](../../examples/personal-domain/README.md)의 5단계를 따릅니다.
7. **기대값 표를 먼저 씁니다.** 신규·수정·삭제 사례마다 Gold 한 행의 기대값을 적어 두고, 실행 뒤 실제 값과 대조합니다. 설계서의 "검증 시나리오" 표에 남깁니다.

- 공통 파일을 직접 고치지 말고 개인 브랜치나 복사본에서 작업합니다.
- 모델 yml의 `config.meta.role`(dimension·fact·mart)은 예시처럼 적되, 오너 같은 카탈로그 정보는 넣지 않습니다(6회차 OpenMetadata).
- 파일 제출은 없습니다. 지표 정의 공유 형식과 기한은 Discord 공지를 따릅니다.

## 수업 후 복습

각자의 Docker 환경에서 오늘 본 Silver → Gold 반영과 테스트를 직접 확인합니다. 환경 요건은 [저장소 README](../../README.md#개인-환경에서-실행하기)를 봅니다.

```bash
git pull --ff-only
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build    # 이미 준비한 환경은 --no-build
./labs/session01/demo.sh          # 1회차 세 사례가 없을 때만 새로 만듭니다
```

1. [Explorer 안내](../../tools/explorer/README.md)에 따라 Explorer를 켭니다. 워크시트 [B]의 세 예측을 먼저 적습니다.
2. dbt가 아는 모델·테스트와, 실제로 Spark에 보내는 SQL을 봅니다.

   ```bash
   ./labs/session05/lab.sh dag                             # source 3개, 모델 5개, 테스트 15개
   ./labs/session05/lab.sh compiled mart_order_settlement  # ref·source가 실제 테이블 이름으로 바뀐 SQL
   ```

3. 1회차 철회 사례를 층마다 나란히 보고, 모든 주문의 Gold가 Silver와 맞는지 봅니다.

   ```bash
   ./labs/session05/lab.sh s01-demo-d trace    # Silver 현재 상태·Silver core·Gold와 규칙으로 계산한 값
   ./labs/session05/lab.sh check               # not_same이 0이면 모든 주문이 같음
   ./labs/session05/lab.sh freshness           # 층별 마지막 commit 시각
   ./labs/session05/lab.sh test                # 테스트 15개만 다시 실행
   ```

4. 새 주문 한 건으로 Silver 갱신 → dbt build → 잘못된 정정 → 되돌리기를 따라갑니다. 실행마다 새 키를 쓰므로 여러 번 실행해도 됩니다. Silver 갱신과 dbt build를 세 번씩 하며, 1분 안팎 걸립니다(dbt build 한 번에 몇 초, 환경마다 다름).

   ```bash
   ./labs/session05/demo.sh                    # 키를 직접 정하려면 ./labs/session05/demo.sh s05-my-run-1
   ```

   2단계 출력의 `"gold": null`로 예측 1을, 4단계의 `PASS=20`과 `net_paid: -10000`, 이어지는 `lab.sh rule`의 `FAIL 1`로 예측 3을 확인합니다. 마지막 `lab.sh rule`은 `PASS=1`입니다.

5. Explorer에서 `5회차 · …` 예제를 차례로 실행하고, 워크시트 [D]의 관찰 포인트와 대조합니다. 예측 2는 `5회차 · 조인 전에 묶기`에서 `demo.sh`가 만든 주문의 `joined_paid`로 확인합니다.
6. 내 도메인의 지표 정의와 Gold 모델·테스트 초안을 정리합니다. 복습 과제의 형식·기한은 Discord 공지를 따릅니다.

`lab.sh`는 조회만 합니다. Silver·Gold는 SELECT만 하고, dbt는 목록(`ls`)·컴파일(`compile`)·테스트(`test`)만 실행해 모델을 다시 만들지 않습니다. `lab.sh rule`은 `dbt/` 폴더를 컨테이너 안의 임시 폴더에 복사해 규칙 파일 하나를 더한 뒤 테스트하고, 저장소의 `dbt/`는 바꾸지 않습니다. 데이터를 넣고 Silver·Gold를 다시 만드는 것은 `demo.sh`뿐이며, 새 `s05-` 키의 주문·결제 한 건과 환불 두 건만 넣고 바꿉니다. 주문 시각은 실행 시각이라 1회차 사례와 같은 날짜의 Gold 집계에 섞이지 않습니다.

끝나면 `./scripts/stop.sh`로 데이터를 유지한 채 중지합니다.

## 다음 회차 예고

6회차에는 이미 보고한 숫자가 바뀌는 경우를 다룹니다. 지난 날짜 주문의 정정·삭제가 일별 Gold를 어떻게 바꾸는지(소급 정정), 매번 전체를 다시 만드는 대신 바뀐 부분만 반영하는 증분 모델과 재처리, 모델 yml의 계약(`contract`)이 막아 주는 변경, OpenMetadata에서 리니지·용어집·오너를 관리하는 방법입니다. 오늘 정의한 내 도메인 지표를 가지고 옵니다.

## 참고 문서

- [dbt — Models](https://docs.getdbt.com/docs/build/models): 모델 하나 = SELECT 하나
- [dbt — Sources](https://docs.getdbt.com/docs/build/sources): `source()`와 dbt 밖에서 만든 입력
- [dbt — ref](https://docs.getdbt.com/reference/dbt-jinja-functions/ref): 모델 사이 의존 관계와 실행 순서
- [dbt — Materializations](https://docs.getdbt.com/docs/build/materializations): table·view·incremental
- [dbt — Custom schemas](https://docs.getdbt.com/docs/build/custom-schemas): `generate_schema_name`과 기본 스키마 이름 규칙
- [dbt — Data tests](https://docs.getdbt.com/docs/build/data-tests): 스키마 테스트(generic)와 단일 테스트(singular), 0행이면 통과
- [dbt — build](https://docs.getdbt.com/reference/commands/build): 모델과 테스트를 DAG 순서로, 실패 시 하류 SKIP
- [dbt — Spark setup](https://docs.getdbt.com/docs/local/connect-data-platform/spark-setup): Thrift 연결
- [dbt — Apache Spark configurations](https://docs.getdbt.com/reference/resource-configs/spark-configs): `file_format: iceberg`와 table materialization
- [Iceberg 1.10 — Spark DDL: REPLACE TABLE AS SELECT](https://iceberg.apache.org/docs/1.10.0/spark-ddl/): 테이블 내용을 통째로 바꾸고 snapshot 이력을 남김

## 데이터 흐름

![데이터 흐름](../../docs/diagrams/01-data-flow.png)

그림 설명과 편집 원본은 [그림 안내](../../docs/diagrams/README.md)에 있습니다.
