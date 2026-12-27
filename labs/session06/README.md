# 6회차 — 이미 보고한 숫자가 바뀔 때: 소급 정정·증분 재처리와 dbt 계약

**목표: 지난 날짜의 Gold 숫자가 왜, 언제, 얼마나 바뀌는지 설명하고, 바뀐 부분만 다시 계산하는 증분 모델이 무엇을 놓치는지와 그때 어떻게 다시 맞추는지 보여 준다. 모델의 열 모양은 계약으로 지키고, 바뀐 열이 어디까지 닿는지 계보로 찾는다.**

5회차에는 dbt가 Silver core와 Gold를 매번 통째로 다시 만드는 것을 봤습니다. 오늘은 그 Gold의 숫자가 "이미 보고한 뒤에" 바뀌는 경우를 다룹니다. 1부는 지난 날짜 주문의 환불·결제 취소가 나중에 들어올 때(소급 정정)와, 같은 계산을 증분(incremental)으로 바꿨을 때 생기는 차이와 재처리입니다. 2부는 모델 yml의 계약(`contract: {enforced: true}`)이 무엇을 막는지와 계보(lineage)입니다.

## 수업 형식

- 6회차는 두 번에 나눠 진행합니다. **1부(60분)** 소급 정정과 증분·재처리, **2부(60분)** dbt 계약과 계보·내 도메인 적용입니다. 날짜와 시간은 Discord 공지를 따릅니다.
- 1부만 끝내도 결과가 맞도록 짰습니다. 1부는 2부의 도구(계약·계보)를 쓰지 않습니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 학생은 결과를 보기 전에 먼저 예측하고, 화면의 실제 결과와 대조합니다. 예측 칸은 워크시트 [B]의 세 곳(1부 두 곳, 2부 한 곳)입니다.
- 수업 중에는 Docker를 띄우지 않고 파일도 제출하지 않습니다. 관찰 메모는 선택입니다.
- 오늘 강사가 넣는 사례는 **2026-12-01에 주문한 결제 100,000원**입니다. 이 주문에 환불 30,000원이 나중에 들어오고, 그다음 결제가 취소됩니다. 1회차·4회차·5회차 사례는 바꾸지 않고 읽기만 합니다.

## 수업 전 준비

1. 최신 자료를 받습니다. 저장소 폴더 맨 위에서:

   ```bash
   git pull --ff-only
   ```

2. [`sql/student-worksheet.sql`](sql/student-worksheet.sql)을 편집기에 열어 둡니다. 수업 중에는 이 파일 하나만 씁니다. [D]만 Spark SQL이므로 파일 전체를 한 번에 실행하지 않습니다.
3. 1부 전에 [`dbt/models/gold/mart_daily_settlement.sql`](../../dbt/models/gold/mart_daily_settlement.sql)(5줄)과 오늘의 증분 모델 [`models/daily_settlement_incremental.sql`](models/daily_settlement_incremental.sql)(주석 빼고 10줄)을 나란히 읽어 옵니다. 다른 곳은 `config(...)`와 `{% if is_incremental() %}` 두 군데뿐입니다.
4. 2부 전에 [`dbt/models/silver/_silver__models.yml`](../../dbt/models/silver/_silver__models.yml)에서 `fct_payment`의 `contract`와 `data_type`을 찾아 둡니다.
5. 5회차에 정의한 내 도메인 지표와 [개인 프로젝트 설계서](../../docs/project-template.md)를 가지고 옵니다. 2부 끝에 "내 지표의 숫자가 나중에 바뀌는 경우"를 적습니다.

## 1부 · 개념 — 소급 정정과 증분·재처리

### 정정이 들어온 날과 숫자가 바뀌는 날은 다르다

Gold는 **주문일 기준**입니다([`mart_order_settlement.sql`](../../dbt/models/gold/mart_order_settlement.sql)이 `dim_order`의 `order_date`를 씀). 환불이 오늘 들어와도 그 환불은 주문일의 줄에 더해집니다.

| 언제 | 원천에서 일어난 일 | 바뀌는 Gold 줄 |
|---|---|---|
| 12/01 | 주문 `s06-late-1-o1`, 결제 100,000원 | 2026-12-01 |
| 수업 날 | 그 결제에 환불 30,000원 | **2026-12-01** (오늘 줄이 아님) |
| 수업 날 | 그 결제를 취소(`status = 'cancelled'`) | **2026-12-01** |

이렇게 지난 날짜의 숫자가 나중에 바뀌는 것을 **소급 정정**이라고 합니다. 12/01 매출을 이미 보고했다면 보고한 숫자와 지금 Gold가 달라집니다. 틀린 것이 아니라 기준이 그렇습니다. 지표 정의에 "어느 날짜 기준인지"와 "지난 날짜가 언제까지 바뀔 수 있는지"를 함께 적어야 하는 이유입니다.

- 결제가 취소되면 `paid`에서 빠지고, 그 결제에 붙은 환불도 `refunded`에서 빠집니다(5회차 지표 정의: 환불은 결제도 성공일 때만 셈). 환불 행은 Silver에 그대로 남습니다.
- 반대로 "정정이 들어온 날" 기준 지표(예: 환불 처리일 기준 환불액)는 지난 날짜가 바뀌지 않는 대신 주문일과 어긋납니다. 어느 쪽이 맞는지는 지표를 쓰는 사람과 정합니다.

### 보고했던 숫자는 snapshot에 남는다

`mart_daily_settlement`는 `table` 모델이라 dbt를 실행할 때마다 새 snapshot이 생깁니다(5회차). 지난 snapshot에는 그때의 숫자가 그대로 있어서 Iceberg time travel(`VERSION AS OF <snapshot_id>`)로 다시 읽을 수 있습니다.

- `./labs/session06/lab.sh s06-late-1 refund`·`cancel`은 정정 전 snapshot 번호를 먼저 적어 두고, dbt build 뒤 그 snapshot과 지금을 날짜 줄 단위로 비교합니다.
- `./labs/session06/lab.sh s06-late-1 history`는 그 날짜 줄을 최근 snapshot마다 보여 줍니다. "그때 보고한 숫자"를 확인하는 방법입니다.
- snapshot은 영원하지 않습니다. 만료(expire)하면 그 시점으로 돌아갈 수 없습니다. 보고 시점의 숫자를 계속 남겨야 한다면 따로 저장합니다. 만료는 7회차에서 다룹니다.

### table과 incremental — 다시 계산하는 범위

| | `table` (`mart_daily_settlement`) | `incremental` (`daily_settlement_incremental`) |
|---|---|---|
| 실행할 때마다 | 모든 날짜를 다시 계산해 테이블을 통째로 바꿈 | 처음에는 모든 날짜, 그 뒤로는 **다시 볼 기간**의 날짜만 계산해 기존 테이블에 MERGE |
| 정정 반영 | 항상(다음 dbt 실행 때) | 다시 볼 기간 안의 날짜만 |
| 비용 | 데이터가 커지면 매번 커짐 | 다시 볼 기간만큼 |
| 다시 맞추기 | 필요 없음 | `--full-refresh`(모두 다시 만들기) |

오늘의 증분 모델 [`models/daily_settlement_incremental.sql`](models/daily_settlement_incremental.sql)은 `mart_daily_settlement`와 같은 계산입니다.

```sql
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
```

- `is_incremental()`은 테이블이 이미 있고 `--full-refresh`가 아닐 때 참입니다. 그래서 처음 실행은 `where` 없이 모든 날짜를 만듭니다.
- `unique_key='order_date'`와 `incremental_strategy='merge'`로 dbt는 `merge into session06.daily_settlement_incremental … on order_date … when matched then update set * when not matched then insert *`를 Spark에 보냅니다. Iceberg MERGE(4회차에서 Silver에 쓴 것과 같은 문장)입니다.
- `lookback_days`(다시 볼 기간)는 오늘(UTC) 기준 며칠 전 주문일부터 다시 계산할지입니다. 기본 3일이고 `--vars`로 바꿉니다. `./labs/session06/lab.sh incremental --lookback 40`이 그렇게 실행합니다.
- `built_at`은 그 줄을 마지막으로 계산한 시각입니다. 다시 볼 기간 밖의 줄은 예전 시각을 그대로 갖고 있습니다.
- 이 모델은 공통 dbt 프로젝트(`dbt/`)에 넣지 않았습니다. 넣으면 5회차의 모델 수·테스트 수·`PASS=20`이 바뀌기 때문입니다. `./labs/session06/lab.sh incremental`이 컨테이너 안 임시 복사본 프로젝트에만 이 파일을 더해 실행하고, 결과는 실습용 네임스페이스 `lake.session06`에만 씁니다.

### 다시 볼 기간이 놓치는 세 가지

증분 모델은 "최근 며칠만 바뀐다"는 가정 위에 있습니다. 그 가정이 깨지는 경우가 소급 정정입니다.

| 경우 | 오늘 사례 | 증분 테이블 | 전체 계산과 대조하면 |
|---|---|---|---|
| 지난 날짜 주문이 늦게 들어옴 | 2026-12-01 주문이 오늘 들어옴 | 그 날짜 줄이 없음 | `증분에 없음` |
| 지난 날짜 주문이 정정됨 | 환불 30,000원, 결제 취소 | 예전 숫자 그대로 | `다름` |
| 지난 날짜의 주문이 모두 빠짐 | (오늘은 재현하지 않음) | MERGE는 줄을 지우지 않아 남음 | `전체에 없음` |

- 세 경우 모두 dbt 실행은 성공(`PASS=1`)합니다. 증분 테이블이 틀렸다는 것은 전체 계산과 대조해야 보입니다. `./labs/session06/lab.sh compare`와 Explorer `6회차 · 1부 · 증분과 전체 · 날짜별 대조`가 그 대조입니다.
- 고치는 방법은 둘입니다. 다시 볼 기간을 늘려 그 날짜까지 다시 계산하거나(`--lookback`), 처음부터 다시 만듭니다(`full-refresh`). 필요한 일수는 대조 결과의 `days_ago`로 압니다.
- 실무에서는 "정정이 들어올 수 있는 가장 오래된 날짜"(예: 환불 가능 기간 30일)로 다시 볼 기간을 정하고, 그보다 오래된 정정에 대비해 정기적으로 전체 재처리나 전체 대조를 둡니다.

### 전체 재처리 — `--full-refresh`

`./labs/session06/lab.sh full-refresh`는 `dbt run --full-refresh --select daily_settlement_incremental`입니다. 증분 테이블을 지우고 모든 날짜로 다시 만듭니다.

- 결과는 전체 계산(`mart_daily_settlement`)과 모든 날짜가 같아집니다. 증분 실습의 **되돌리기**가 이 명령입니다.
- 이 버전(dbt-spark 1.9.3)은 Iceberg 증분 테이블을 full-refresh할 때 테이블을 지우고 새로 만듭니다. 그래서 그 테이블의 snapshot 이력이 처음부터 다시 시작합니다. 매번 `create or replace`하는 `table` 모델은 이력이 남는 것과 다릅니다(Explorer `6회차 · 1부 · 증분 테이블 이력`).
- 재처리는 데이터가 클수록 오래 걸리고, 그동안 소비자는 이전 내용이나 빈 테이블을 볼 수 있습니다. 운영에서 언제 돌릴지는 8회차(Airflow)에서 다룹니다.

### 언제 증분으로 바꾸나

| 먼저 볼 것 | 증분이 맞음 | `table`이 맞음 |
|---|---|---|
| 전체 계산 시간 | 갱신 주기 안에 못 끝남 | 여유 있게 끝남(오늘 공통 예제는 1초 안팎) |
| 바뀌는 범위 | 최근 며칠에 몰림 | 아무 날짜나 바뀜 |
| 지난 날짜 정정 | 드물고, 다시 볼 기간을 정할 수 있음 | 자주, 오래된 날짜까지 |
| 틀렸을 때 다시 맞추기 | full-refresh를 돌릴 시간이 있음 | — |

- 증분은 빠르게 하려고 정확성의 일부를 가정에 맡기는 선택입니다. 바꾸기 전에 `table` 결과를 정답으로 두고 날짜별로 대조합니다.
- 4회차 Silver는 증분이 아닙니다. 매번 Bronze 전체를 읽어 키별 최신 버전을 고르므로 오래된 키가 바뀌어도 반영합니다. 오늘의 증분은 읽는 범위를 주문일(최근 3일)로 자르므로 그 밖의 날짜를 놓칩니다. 같은 MERGE 문장이라도 입력을 전부 읽느냐, 잘라 읽느냐가 다릅니다.

## 1부 · Explorer 대조와 예측

조회마다 **예측 → 실행 → 대조** 순서로 진행합니다. Explorer의 시각은 UTC입니다(한국 시각 = UTC + 9시간). 강사 화면은 아래 `./labs/session06/lab.sh`와 같은 순서·같은 SQL로 실행하고, 키는 `s06-class-…`처럼 다를 수 있습니다.

### 증분 테이블 처음 만들기

1. 강사가 `./labs/session06/lab.sh incremental`을 처음 실행합니다. 테이블이 없어서 모든 날짜를 만듭니다.
2. `6회차 · 1부 · 증분과 전체 · 날짜별 대조`를 실행합니다. 모든 날짜가 `같음`입니다.

### 지난 날짜 주문이 늦게 들어오면

1. 강사가 `./labs/session06/lab.sh s06-late-1 order`로 2026-12-01 주문을 넣습니다. Silver 갱신과 `dbt build`까지 합니다.
2. `6회차 · 1부 · 지난 날짜 주문 · s06- 키의 주문일과 Gold 금액`에서 `ordered_at`이 2026-12-01 03:00(UTC), `order_date`가 2026-12-01인 것을 봅니다. 오늘 넣었지만 오늘 주문이 아닙니다.
3. 강사가 증분을 다시 실행합니다(다시 볼 기간 3일). 날짜별 대조에서 2026-12-01이 `증분에 없음`입니다. 강사가 `full-refresh`로 다시 맞춥니다.

### 지난 날짜에 환불이 들어오면 — 예측 1·2

먼저 예측 1을 적습니다. 오늘 환불 30,000원이 들어오면 일별 Gold의 어느 날짜 줄, 어느 열이 얼마에서 얼마로 바뀔까요?

1. 강사가 `./labs/session06/lab.sh s06-late-1 refund`를 실행합니다. 출력의 `바뀐 열 (2026-12-01): refunded 0 → 30,000, net_paid 100,000 → 70,000`을 봅니다.
2. `6회차 · 1부 · 소급 정정 · 2026-12-01 일별 Gold와 주문별 금액`으로 일별 줄과 주문 줄을 나란히 봅니다.
3. `6회차 · 1부 · 보고했던 숫자 · 일별 Gold는 dbt 실행마다 새 snapshot`에서 방금 생긴 snapshot을 봅니다. 정정 전 숫자는 그 앞 snapshot에 남아 있습니다.

이어서 예측 2를 적습니다. 다시 볼 기간 3일짜리 증분을 돌리면 증분 테이블의 2026-12-01 줄은 얼마일까요?

4. 강사가 `./labs/session06/lab.sh incremental`을 실행합니다. 2026-12-01이 `다름`(증분 100,000 / 전체 70,000)이고 `마지막 실행에서 다시 계산`이 `아니요`입니다.
5. 강사가 `./labs/session06/lab.sh incremental --lookback 40`으로 다시 볼 기간을 늘립니다. 모든 날짜가 `같음`이 됩니다.
6. `6회차 · 1부 · 증분 테이블 이력 · merge와 full-refresh`에서 증분 실행마다 snapshot이 이어 붙는 것을 봅니다.

### 결제가 취소되면

1. 강사가 `./labs/session06/lab.sh s06-late-1 cancel`을 실행합니다. 2026-12-01 줄의 `paid`·`refunded`·`net_paid`가 모두 0이 됩니다. 환불 행은 Silver에 남아 있지만 결제가 성공이 아니라 세지 않습니다.
2. 강사가 `./labs/session06/lab.sh full-refresh`로 증분 테이블을 다시 맞추고, `./labs/session06/lab.sh s06-late-1 history`로 2026-12-01 줄이 100,000 → 70,000 → 0으로 바뀐 기록을 봅니다.

### 어느 쪽부터 볼까 — 1부 진단

| 관찰 | 먼저 확인할 것 |
|---|---|
| 지난 날짜 숫자가 바뀜 | 그 날짜의 주문(`6회차 · 1부 · 지난 날짜 주문`)과 `history`. 정정이 들어온 날이 아니라 주문일 줄이 바뀝니다. |
| 증분 테이블만 전체 계산과 다름 | 날짜별 대조의 `다름` 날짜와 `days_ago`. 다시 볼 기간보다 오래된 날짜입니다. |
| 증분 테이블에 날짜가 없음 | 그 날짜의 주문이 마지막 증분 실행 뒤에 늦게 들어왔습니다. |
| 증분 테이블에만 날짜가 남음 | 그 날짜의 주문이 모두 빠졌는데 MERGE가 지우지 않았습니다. `full-refresh`합니다. |
| 전체 계산(`mart_daily_settlement`)도 예전 숫자 | 정정 뒤 Silver 갱신과 `dbt build`가 돌았는지(5회차 `./labs/session05/lab.sh freshness`) |

## 2부 · 개념 — dbt 계약과 계보

### 테스트는 만든 뒤에, 계약은 만들기 전에

5회차의 데이터 테스트는 테이블을 만든 **뒤에** 값을 검사합니다. 모델 계약은 테이블을 만들기 **전에** 열 모양을 검사합니다.

| | 계약 (`contract: {enforced: true}`) | 데이터 테스트 (5회차) |
|---|---|---|
| 검사하는 것 | 열 이름·타입·개수 | 값(키 중복, 빈 값, 관계, 금액 규칙) |
| 언제 | 테이블을 만들기 전(모델 SQL의 결과 열을 yml과 비교) | 테이블을 만든 뒤 |
| 실패하면 | 그 모델을 만들지 않음. 기존 테이블 그대로 | 테이블은 이미 새 내용. 하류만 SKIP |
| 적는 곳 | 모델 yml의 `config.contract`와 열마다 `data_type` | 모델 yml의 `tests:`, `dbt/tests/*.sql` |

이 저장소의 모델 5개는 모두 계약을 켜 두었습니다. 예를 들어 `fct_payment`는 `payment_id string, order_id string, amount bigint, status string`입니다.

- 누군가 `fct_payment.sql`에서 `amount`를 문자열로 바꾸거나 이름을 바꾸면, 하류(`fct_refund`, 두 Gold 마트, 대시보드)가 깨지기 전에 그 모델에서 멈춥니다.
- 계약을 바꾸는 것이 의도한 변경이라면 모델 SQL과 yml을 **함께** 고치고, 하류(아래 계보)와 합의한 뒤 머지합니다. 계약은 "말없이 바뀌는 것"을 막는 장치입니다.
- Spark(dbt-spark 1.9.3)에서는 계약에 `not_null` 같은 제약 조건을 적어도 강제되지 않습니다. 그래서 값은 계속 데이터 테스트로 지킵니다.

### 계약 실패 출력 읽는 법

`./labs/session06/lab.sh contract-break type`은 임시 복사본 프로젝트에서 `fct_payment.sql`의 select 줄만 `cast(amount as string) amount`로 바꿔 `dbt run --select fct_payment`를 합니다. 저장소의 `dbt/`는 바꾸지 않습니다.

```text
This model has an enforced contract that failed.
| column_name | definition_type | contract_type | mismatch_reason    |
| ----------- | --------------- | ------------- | ------------------ |
| amount      | STRING_TYPE     | BIGINT_TYPE   | data type mismatch |
```

- `definition_type`은 모델 SQL이 내는 타입, `contract_type`은 yml에 적은 타입입니다.
- `mismatch_reason`은 세 가지입니다. `data type mismatch`(타입이 다름), `missing in definition`(yml에는 있는데 SQL에 없음), `missing in contract`(SQL에는 있는데 yml에 없음). 열 이름을 바꾸면(`contract-break rename`) 뒤의 두 줄이 함께 나옵니다.
- 오류 줄은 `[ERROR]: in model fct_payment`와 `Compilation Error`이고, 요약은 `Done. PASS=0 WARN=0 ERROR=1`입니다. 실행 전·뒤 `lake.silver.fct_payment`의 snapshot 번호가 같습니다. 테이블은 바뀌지 않았습니다.

짝 명령 `./labs/session06/lab.sh contract-ok`는 저장소 `dbt/` 그대로 `dbt build --select fct_payment`를 합니다. 계약을 통과해 테이블을 새로 만들고(새 snapshot, 같은 행) 그 모델의 테스트 4개를 돌립니다(`PASS=5`).

### 계보 — 바뀐 열이 어디까지 닿나

dbt는 모델 SQL의 `ref()`·`source()`로 의존 관계를 압니다(5회차 DAG). 같은 정보를 거꾸로 읽으면 "이 모델이 바뀌면 영향받는 곳"이 됩니다. `./labs/session06/lab.sh lineage fct_payment`가 그것을 보여 줍니다.

```text
상류 (이 모델이 읽는 것, 가까운 순):
  1단계  source silver.payments
하류 (이 모델을 읽는 것, 가까운 순):
  1단계  silver.fct_refund, gold.mart_order_settlement
  2단계  gold.mart_daily_settlement
```

- 1부의 결제 취소가 2026-12-01 일별 줄까지 닿은 길이 이 하류 목록입니다. Explorer `6회차 · 2부 · 계보를 데이터로 · 결제 한 건이 닿는 Gold 행`이 같은 길을 데이터로 따라갑니다.
- dbt가 아는 것은 테이블 단위 계보입니다. "`fct_payment.amount`가 `mart_order_settlement.paid`와 `net_paid`로 간다" 같은 **열 단위 계보**는 OpenMetadata 같은 카탈로그가 컴파일된 SQL을 읽어 만듭니다.

### 오너와 카탈로그 — OpenMetadata

이 저장소는 정본을 둘로 나눕니다. 모델·열 정의·계약·테스트·역할(`meta.role`)은 **dbt 코드**가, 오너·용어집·열 단위 계보 같은 카탈로그 정보는 **OpenMetadata**가 정본입니다. 그래서 dbt yml에는 오너를 적지 않습니다(`scripts/tests/test_dbt_governance.py`가 막음). 한 정보를 두 곳에 적으면 언젠가 둘이 달라지기 때문입니다.

- OpenMetadata는 선택 구성입니다. 기본 스택보다 메모리가 약 3 GB 더 들고 이미지도 커서, 라이트 구성(Docker 4 GB)에서는 띄우지 않습니다. 켜는 방법과 확인할 결과는 [dbt 기반 거버넌스 문서](../../docs/governance.md)에 있습니다.
- OpenMetadata 없이도 오늘 실습은 끝까지 됩니다. 테이블 단위 계보는 `./labs/session06/lab.sh lineage`(dbt manifest)로, 열 모양은 계약으로, 값은 테스트로 봅니다.

## 2부 · Explorer 대조와 예측

### 계약이 막는 변경 — 예측 3

먼저 예측합니다. 임시 복사본에서 `amount`를 문자열로 바꾸고 `dbt run`을 하면, 언제 실패하고 `lake.silver.fct_payment`는 어떻게 될까요?

1. `6회차 · 2부 · 계약이 지키는 열 · fct_payment 열 이름과 타입`에서 `amount bigint`를 봅니다.
2. `6회차 · 2부 · 계약 실패 전후 · fct_payment snapshot`을 실행해 맨 위 snapshot을 적어 둡니다.
3. 강사가 `./labs/session06/lab.sh contract-break type`을 실행합니다. 같은 예제를 다시 실행하면 맨 위 snapshot이 그대로입니다.
4. 강사가 `./labs/session06/lab.sh contract-ok`를 실행합니다. 같은 예제에 새 snapshot이 하나 생깁니다(행 수 그대로).

### 계보를 데이터로

1. 강사가 `./labs/session06/lab.sh lineage fct_payment`로 하류 목록을 띄웁니다.
2. `6회차 · 2부 · 계보를 데이터로 · 결제 한 건이 닿는 Gold 행`에서 1부의 결제 `s06-late-1-p1`(취소됨)이 Silver core에는 남고(`core_amount` 100,000) 주문·일별 Gold에서는 0으로 세어지는 것을 봅니다.

### 어느 쪽부터 볼까 — 2부 진단

| 관찰 | 먼저 확인할 것 |
|---|---|
| `dbt run`이 `enforced contract that failed` | 표의 `mismatch_reason`. SQL과 yml 중 어느 쪽이 의도한 변경인지 정하고, 하류와 합의한 뒤 둘을 함께 고칩니다. |
| 계약은 통과하는데 값이 이상함 | 계약은 열 모양만 봅니다. 값 규칙은 데이터 테스트(5회차)로 더합니다. |
| 열을 바꾸려는데 누가 쓰는지 모름 | `./labs/session06/lab.sh lineage <모델>`의 하류 목록. 열 단위와 오너는 카탈로그(OpenMetadata)에서 봅니다. |

## Explorer `6회차 · …` 예제

Explorer의 **SQL** 탭에서 **6회차** 버튼을 누르면 아래 8개가 수업 순서대로 있습니다(1부 5개 → 2부 3개). 모두 조회만 합니다. 4·5번은 `./labs/session06/lab.sh incremental`을 한 번 실행해 `lake.session06.daily_settlement_incremental`이 생긴 뒤에 됩니다.

| 예제 | 보는 것 |
|---|---|
| `6회차 · 1부 · 지난 날짜 주문 · s06- 키의 주문일과 Gold 금액` | s06- 주문의 `ordered_at`·`order_date`, 결제 상태, 주문 Gold 금액 |
| `6회차 · 1부 · 소급 정정 · 2026-12-01 일별 Gold와 주문별 금액` | 2026-12-01 일별 줄과 그날 주문 줄 |
| `6회차 · 1부 · 보고했던 숫자 · 일별 Gold는 dbt 실행마다 새 snapshot` | 일별 마트의 snapshot 시각·번호·행 수 |
| `6회차 · 1부 · 증분과 전체 · 날짜별 대조` | 증분 테이블과 전체 계산의 날짜별 `같음`·`다름`·`증분에 없음`·`전체에 없음`, `built_at`, `days_ago` |
| `6회차 · 1부 · 증분 테이블 이력 · merge와 full-refresh` | 증분 테이블의 snapshot과 추가·삭제 행 수 |
| `6회차 · 2부 · 계약이 지키는 열 · fct_payment 열 이름과 타입` | `DESCRIBE TABLE lake.silver.fct_payment` |
| `6회차 · 2부 · 계약 실패 전후 · fct_payment snapshot` | `fct_payment`의 최근 snapshot 5개 |
| `6회차 · 2부 · 계보를 데이터로 · 결제 한 건이 닿는 Gold 행` | s06- 결제의 Silver·Silver core·주문 Gold·일별 Gold |

## 내 도메인에 적용

오늘의 질문을 내 도메인 지표에 그대로 던집니다. 초안은 설계서에 적고, 연결 실행은 각자의 환경에서 합니다.

| 질문 | 공통 예제의 답 | 도메인 예시 |
|---|---|---|
| 지표는 어느 날짜 기준인가 | 주문일(Asia/Seoul) | 항공 예약: 예약일 기준 vs 탑승일 기준 / 대출: 상환 예정일이 속한 월 |
| 지난 날짜가 나중에 바뀌는 일 | 환불, 결제 취소 | 예약 취소·오입력 정정 / 상환 정정·취소 / 품질 기준이 안 맞아 철회된 검사 |
| 얼마나 지난 날짜까지 바뀌나 | 환불 가능 기간(예: 30일) | 월말 연체율이면 마감 뒤 며칠까지 정정을 받는지 |
| 다시 볼 기간과 전체 재처리 주기 | 3일 + 필요할 때 `full-refresh` | 새 품질 기준이 나오면 전체 다시 계산(Silver → Gold) |
| 계약을 걸 모델 | 5개 모두 | 소비자가 직접 읽는 Gold와 그 바로 앞 Silver core |
| 바뀌면 누가 영향받나 | `lineage fct_payment`의 하류 | 내 Gold를 읽는 대시보드·리포트·다른 마트 |

- 지표 정의 한 문장(5회차)에 "기준 날짜"와 "지난 날짜가 바뀔 수 있는 기간"을 덧붙입니다. 예: "월말 연체율 = 그 달 말일 기준 연체 대출 수 ÷ 대출 수. 상환 정정은 다음 달 5일까지 반영하고 그 뒤에는 전체 재처리로 다시 계산한다."
- 증분으로 바꾸고 싶다면 먼저 `table`로 만든 결과를 정답으로 두고, 오늘처럼 날짜(또는 키)별로 대조하는 SELECT를 함께 만듭니다.
- 내 모델에도 `contract: {enforced: true}`와 열마다 `data_type`을 적습니다. `config.meta`에는 `role`만 적고 오너는 적지 않습니다.
- 공통 파일을 직접 고치지 말고 개인 브랜치나 복사본에서 작업합니다. 파일 제출은 없습니다. 공유 형식과 기한은 Discord 공지를 따릅니다.

## 수업 후 복습

각자의 Docker 환경에서 오늘 본 소급 정정, 증분과 재처리, 계약 실패를 직접 확인합니다. 환경 요건은 [저장소 README](../../README.md#개인-환경에서-실행하기)를 봅니다. 1부 실습은 원천에 주문을 넣어 Bronze까지 이어지므로 전체 구성에서 실행합니다.

**명령은 모두 저장소 폴더 맨 위(`README.md`가 있는 폴더)에서 칩니다.** `cd scripts`나 `cd labs/session06`으로 들어가지 않습니다. 도구 이름만 치지 않고 `./labs/session06/lab.sh compare`처럼 경로까지 씁니다. `./scripts/lab.sh`는 Docker Compose를 부르는 다른 도구라서 회차 실습 명령을 받지 않습니다.

아래 출력은 모두 격리 환경에서 이 순서대로 실행해 받은 값입니다. snapshot 번호·시각, 그리고 다른 날짜의 금액은 환경과 실행마다 다릅니다.

### 준비

저장소 폴더 맨 위에서:

```bash
git pull --ff-only
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build    # 이미 준비한 환경은 --no-build
./labs/session01/demo.sh          # 1회차 세 사례가 없을 때만 새로 만듭니다
./scripts/lab.sh -f compose.yaml -f compose.observers.yaml up -d --build --no-deps explorer
```

마지막 줄은 Explorer를 오늘 예제가 들어간 화면으로 다시 띄웁니다. 브라우저에서 <http://localhost:28090>을 열고 **SQL** 탭의 **6회차** 버튼을 누릅니다. 격리 환경에서 `./scripts/bootstrap.sh --no-build`는 51초, `./labs/session01/demo.sh`는 95초 걸렸습니다.

### 복습 단계 한눈에

명령은 모두 저장소 폴더 맨 위에서 칩니다. 키 `s06-late-1`을 이미 썼다면 `s06-late-2`처럼 새 키로 칩니다.

| 단계 | 할 일 | 명령 | 제대로 되면 보이는 것 | 막히면 먼저 볼 곳 |
|---|---|---|---|---|
| 1 | 예측 세 개 적기 | 워크시트 [B] | — | — |
| 2 | 증분 테이블 처음 만들기 | `./labs/session06/lab.sh incremental` | `테이블이 없어서 처음에는 모든 날짜를 만들었어요`, `다름 0` | 오류가 나면 `./scripts/lab.sh ps`로 `runner`·`spark`가 떠 있는지 |
| 3 | 지난 날짜 주문 넣기 | `./labs/session06/lab.sh s06-late-1 order` | `일별 Gold mart_daily_settlement · 2026-12-01: 주문 1건 · paid 100,000` | 이벤트를 기다리다 멈추면 `./labs/session03/lab.sh job` |
| 4 | 늦게 온 주문과 증분 | `./labs/session06/lab.sh incremental` | `2026-12-01  증분에 없음` | — |
| 5 | 다시 맞추기 | `./labs/session06/lab.sh full-refresh` | `다름 0 · 증분에 없음 0` | — |
| 6 | 지난 날짜에 환불 | `./labs/session06/lab.sh s06-late-1 refund` | `바뀐 열 (2026-12-01): refunded 0 → 30,000, net_paid 100,000 → 70,000` | `이미 넣었어요`가 나오면 새 키로 3단계부터 |
| 7 | 다시 볼 기간 3일 | `./labs/session06/lab.sh incremental` | `2026-12-01  다름  100,000  70,000` | — |
| 8 | 다시 볼 기간 늘리기 | `./labs/session06/lab.sh incremental --lookback 40` | `다름 0` | 아직 `다름`이면 안내 줄의 `--lookback` 일수로 |
| 9 | 결제 취소 | `./labs/session06/lab.sh s06-late-1 cancel` | `바뀐 열 (2026-12-01): paid 100,000 → 0, refunded 30,000 → 0, net_paid 70,000 → 0` | — |
| 10 | 대조만 | `./labs/session06/lab.sh compare` | `2026-12-01  다름  70,000  0` | 테이블이 없다는 안내면 2단계 |
| 11 | 다시 맞추기 | `./labs/session06/lab.sh full-refresh` | `다름 0` | — |
| 12 | 보고했던 숫자 | `./labs/session06/lab.sh s06-late-1 history` | 2026-12-01 줄이 `100,000` → `70,000` → `0` | — |
| 13 | 공통 기대값 그대로인지 | `./labs/session04/lab.sh check`, `./labs/session05/lab.sh check` | 키당 2행↑ `0`, `다름 0` | `Gold에 없음`이면 dbt build가 안 돈 것 |
| 14 | 1부 Explorer 대조 | `6회차 · 1부 · …` 예제 1\~5 | 워크시트 [D] D-1\~D-5의 관찰 포인트 | 4·5번이 테이블 없음이면 2단계 |
| 15 | 계약 깨 보기(타입) | `./labs/session06/lab.sh contract-break type` | `data type mismatch`, 실행 전·뒤 snapshot_id 같음 | — |
| 16 | 계약 깨 보기(이름) | `./labs/session06/lab.sh contract-break rename` | `missing in definition`, `missing in contract` | — |
| 17 | 계약 지키기(짝) | `./labs/session06/lab.sh contract-ok` | `Done. PASS=5`, 새 snapshot_id | — |
| 18 | 계보 | `./labs/session06/lab.sh lineage fct_payment` | 하류 `silver.fct_refund, gold.mart_order_settlement` / `gold.mart_daily_settlement` | 모델 이름 안내 줄(아래 "자주 하는 실수") |
| 19 | 2부 Explorer 대조 | `6회차 · 2부 · …` 예제 6\~8 | 워크시트 [D] D-6·D-7의 관찰 포인트 | — |
| 20 | 테스트 그대로인지 | `./labs/session05/lab.sh test` | `Done. PASS=15 WARN=0 ERROR=0` | — |
| 21 | 내 도메인 | 위 "내 도메인에 적용" | 기준 날짜·지난 날짜가 바뀌는 기간·다시 볼 기간 | — |

격리 실측 시간: `order`·`refund`·`cancel` 12\~16초(Bronze에 보일 때까지 7\~11초, Silver 갱신 1초, dbt build 4초), `incremental`·`full-refresh` 3\~4초, `trace`·`history`·`compare` 1초 안팎, `contract-break`·`contract-ok` 3초, `lineage` 2초.

### 명령별 출력 (실제 출력 발췌)

표의 기본 출력은 짧은 표입니다. 모든 필드가 필요하면 끝에 `--json`을 붙입니다(예: `./labs/session06/lab.sh compare --json`). snapshot 번호와 시각, 그리고 1회차·4회차·5회차 사례가 만든 다른 날짜(아래 2026-12-25)는 환경과 실행일마다 다릅니다.

#### 1부

**`./labs/session06/lab.sh incremental`** (처음)

```text
증분 실행: 테이블이 없어서 처음에는 모든 날짜를 만들었어요 · Done. PASS=1 WARN=0 ERROR=0 SKIP=0 · 3.5초
증분 lake.session06.daily_settlement_incremental ↔ 전체 lake.gold.mart_daily_settlement 날짜별 대조 (SELECT만 했어요)
날짜 3개: 같음 3 · 다름 0 · 증분에 없음 0 · 전체에 없음 0
  order_date  결과  증분 net_paid  전체 net_paid  증분 refunded  전체 refunded  마지막 실행에서 다시 계산
  2026-10-01  같음  100,000        100,000        0              0              예
  2026-10-19  같음  250,000        250,000        50,000         50,000         예
  2026-12-25  같음  145,000        145,000        55,000         55,000         예
볼 곳: 모든 날짜가 같음이면 증분 테이블이 전체 계산과 맞아요.
```

볼 줄: 첫 줄의 `처음에는 모든 날짜를 만들었어요`와 `다름 0`. 이때는 1회차·4회차·5회차 사례의 날짜만 있습니다.

**`./labs/session06/lab.sh s06-late-1 order`**

```text
지난 날짜 주문을 넣어요: s06-late-1-o1 (2026-12-01 03:00 UTC = 한국 시각 12:00), 결제 s06-late-1-p1 100,000원
lake.bronze.orders에 s06-late-1-o1 이벤트 1개 보여요 (10.82초 기다림)
lake.bronze.payments에 s06-late-1-p1 이벤트 1개 보여요 (0.04초 기다림)
Silver 갱신 1초
dbt build 4초 · Done. PASS=20 WARN=0 ERROR=0 SKIP=0
주문 s06-late-1-o1 · 주문일 2026-12-01 (ordered_at 2026-12-01 03:00:00 UTC) · SELECT만 했어요
  Silver 현재 상태  키             금액     status   is_deleted
  결제              s06-late-1-p1  100,000  success  false
주문 Gold mart_order_settlement: paid 100,000 · refunded 0 · net_paid 100,000
일별 Gold mart_daily_settlement · 2026-12-01: 주문 1건 · paid 100,000 · refunded 0 · net_paid 100,000
일별 Gold 마지막 snapshot: 47015588031618792 (2026-12-24 15:11:56 UTC)
볼 곳: 일별 줄은 이 주문만이 아니라 같은 날짜 주문의 합이에요. 정정은 이 날짜 줄을 바꿔요.
```

볼 줄: `ordered_at 2026-12-01 03:00:00 UTC`와 `일별 Gold … 2026-12-01: 주문 1건 · paid 100,000`. 오늘 넣었지만 2026-12-01 줄이 생깁니다.

**`./labs/session06/lab.sh incremental`** (지난 날짜 주문을 넣은 뒤)

```text
증분 실행: 다시 본 기간 2026-12-21 이후 주문일 (lookback_days 3) · Done. PASS=1 WARN=0 ERROR=0 SKIP=0 · 3.4초
증분 lake.session06.daily_settlement_incremental ↔ 전체 lake.gold.mart_daily_settlement 날짜별 대조 (SELECT만 했어요)
날짜 4개: 같음 3 · 다름 0 · 증분에 없음 1 · 전체에 없음 0
  order_date  결과         증분 net_paid  전체 net_paid  증분 refunded  전체 refunded  마지막 실행에서 다시 계산
  2026-12-01  증분에 없음  -              100,000        -              0              아니요
  2026-10-01  같음         100,000        100,000        0              0              아니요
  2026-10-19  같음         250,000        250,000        50,000         50,000         아니요
  2026-12-25  같음         145,000        145,000        55,000         55,000         예
볼 곳: 다름·증분에 없음인 날짜는 증분 테이블이 마지막으로 계산한 뒤 바뀌었는데 다시 계산되지 않았어요(다시 볼 기간 밖이거나, 정정 뒤 증분을 아직 안 돌림).
      그 날짜까지 다시 보려면 ./labs/session06/lab.sh incremental --lookback 23 이상, 또는 ./labs/session06/lab.sh full-refresh
```

볼 줄: `2026-12-01  증분에 없음`과 `마지막 실행에서 다시 계산  아니요`. 다시 볼 기간(2026-12-21 이후)보다 오래된 날짜라 증분 실행이 그 줄을 만들지 않았습니다.

**`./labs/session06/lab.sh full-refresh`**

```text
전체 재처리(--full-refresh): 증분 테이블을 처음부터 다시 만들었어요 · Done. PASS=1 WARN=0 ERROR=0 SKIP=0 · 2.9초
증분 lake.session06.daily_settlement_incremental ↔ 전체 lake.gold.mart_daily_settlement 날짜별 대조 (SELECT만 했어요)
날짜 4개: 같음 4 · 다름 0 · 증분에 없음 0 · 전체에 없음 0
  order_date  결과  증분 net_paid  전체 net_paid  증분 refunded  전체 refunded  마지막 실행에서 다시 계산
  2026-10-01  같음  100,000        100,000        0              0              예
  2026-10-19  같음  250,000        250,000        50,000         50,000         예
  2026-12-01  같음  100,000        100,000        0              0              예
  2026-12-25  같음  145,000        145,000        55,000         55,000         예
볼 곳: 모든 날짜가 같음이면 증분 테이블이 전체 계산과 맞아요.
```

볼 줄: `같음 4`. 모든 줄의 `마지막 실행에서 다시 계산`이 `예`입니다.

**`./labs/session06/lab.sh s06-late-1 refund`**

```text
오늘 환불을 넣어요: s06-late-1-r1 30,000원 (결제 s06-late-1-p1, 주문일 2026-12-01)
lake.bronze.refunds에 s06-late-1-r1 이벤트 1개 보여요 (6.53초 기다림)
Silver 갱신 1초
dbt build 4초 · Done. PASS=20 WARN=0 ERROR=0 SKIP=0
주문 s06-late-1-o1 (주문일 2026-12-01) · 소급 정정 전후 (SELECT만 했어요)
비교: 정정 전 snapshot 47015588031618792 (2026-12-24 15:11:56 UTC) → 지금 snapshot 582970081152615412 (2026-12-24 15:12:15 UTC)
일별 Gold lake.gold.mart_daily_settlement · 2026-12-01:
  열           정정 전  지금     차이
  order_count  1        1        0
  paid         100,000  100,000  0
  refunded     0        30,000   +30,000
  net_paid     100,000  70,000   -30,000
주문 Gold mart_order_settlement · s06-late-1-o1: paid 100,000 · refunded 30,000 · net_paid 70,000
바뀐 열 (2026-12-01): refunded 0 → 30,000, net_paid 100,000 → 70,000
다른 날짜: 4일 중 바뀐 날짜 없음
볼 곳: 정정은 오늘 들어왔는데 바뀐 줄은 지난 날짜 2026-12-01예요. 이 날짜 숫자를 이미 보고했다면 그 숫자가 바뀐 거예요.
```

볼 줄: `바뀐 열 (2026-12-01): refunded 0 → 30,000, net_paid 100,000 → 70,000`과 `다른 날짜: 4일 중 바뀐 날짜 없음`. 환불은 오늘 들어왔는데 바뀐 줄은 2026-12-01입니다(예측 1).

**`./labs/session06/lab.sh incremental`** (환불 뒤)

```text
증분 실행: 다시 본 기간 2026-12-21 이후 주문일 (lookback_days 3) · Done. PASS=1 WARN=0 ERROR=0 SKIP=0 · 3.1초
증분 lake.session06.daily_settlement_incremental ↔ 전체 lake.gold.mart_daily_settlement 날짜별 대조 (SELECT만 했어요)
날짜 4개: 같음 3 · 다름 1 · 증분에 없음 0 · 전체에 없음 0
  order_date  결과  증분 net_paid  전체 net_paid  증분 refunded  전체 refunded  마지막 실행에서 다시 계산
  2026-12-01  다름  100,000        70,000         0              30,000         아니요
  2026-10-01  같음  100,000        100,000        0              0              아니요
  2026-10-19  같음  250,000        250,000        50,000         50,000         아니요
  2026-12-25  같음  145,000        145,000        55,000         55,000         예
볼 곳: 다름·증분에 없음인 날짜는 증분 테이블이 마지막으로 계산한 뒤 바뀌었는데 다시 계산되지 않았어요(다시 볼 기간 밖이거나, 정정 뒤 증분을 아직 안 돌림).
      그 날짜까지 다시 보려면 ./labs/session06/lab.sh incremental --lookback 23 이상, 또는 ./labs/session06/lab.sh full-refresh
```

볼 줄: `2026-12-01  다름  100,000  70,000`. 증분 테이블은 환불 전 숫자를 그대로 갖고 있습니다(예측 2). 안내 줄의 `--lookback 23`이 이 날짜까지 닿는 최소 일수입니다.

**`./labs/session06/lab.sh incremental --lookback 40`**

```text
증분 실행: 다시 본 기간 2026-11-14 이후 주문일 (lookback_days 40) · Done. PASS=1 WARN=0 ERROR=0 SKIP=0 · 3.2초
증분 lake.session06.daily_settlement_incremental ↔ 전체 lake.gold.mart_daily_settlement 날짜별 대조 (SELECT만 했어요)
날짜 4개: 같음 4 · 다름 0 · 증분에 없음 0 · 전체에 없음 0
  order_date  결과  증분 net_paid  전체 net_paid  증분 refunded  전체 refunded  마지막 실행에서 다시 계산
  2026-10-01  같음  100,000        100,000        0              0              아니요
  2026-10-19  같음  250,000        250,000        50,000         50,000         아니요
  2026-12-01  같음  70,000         70,000         30,000         30,000         예
  2026-12-25  같음  145,000        145,000        55,000         55,000         예
볼 곳: 모든 날짜가 같음이면 증분 테이블이 전체 계산과 맞아요.
```

볼 줄: `다시 본 기간 2026-11-14 이후`와 `2026-12-01  같음  70,000  70,000  …  예`.

**`./labs/session06/lab.sh s06-late-1 cancel`**

```text
결제를 취소로 정정해요: s06-late-1-p1 status success → cancelled (주문일 2026-12-01)
lake.bronze.payments에 s06-late-1-p1 이벤트 2개 보여요 (6.53초 기다림)
Silver 갱신 1초
dbt build 4초 · Done. PASS=20 WARN=0 ERROR=0 SKIP=0
주문 s06-late-1-o1 (주문일 2026-12-01) · 소급 정정 전후 (SELECT만 했어요)
비교: 정정 전 snapshot 582970081152615412 (2026-12-24 15:12:15 UTC) → 지금 snapshot 1095945046906933751 (2026-12-24 15:12:35 UTC)
일별 Gold lake.gold.mart_daily_settlement · 2026-12-01:
  열           정정 전  지금  차이
  order_count  1        1     0
  paid         100,000  0     -100,000
  refunded     30,000   0     -30,000
  net_paid     70,000   0     -70,000
주문 Gold mart_order_settlement · s06-late-1-o1: paid 0 · refunded 0 · net_paid 0
바뀐 열 (2026-12-01): paid 100,000 → 0, refunded 30,000 → 0, net_paid 70,000 → 0
다른 날짜: 4일 중 바뀐 날짜 없음
볼 곳: 정정은 오늘 들어왔는데 바뀐 줄은 지난 날짜 2026-12-01예요. 이 날짜 숫자를 이미 보고했다면 그 숫자가 바뀐 거예요.
```

볼 줄: `바뀐 열 (2026-12-01): paid 100,000 → 0, refunded 30,000 → 0, net_paid 70,000 → 0`. 환불 행은 남아 있지만 결제가 성공이 아니라 `refunded`에서도 빠집니다.

**`./labs/session06/lab.sh compare`** (결제 취소 뒤, 증분 실행 전)

```text
증분 lake.session06.daily_settlement_incremental ↔ 전체 lake.gold.mart_daily_settlement 날짜별 대조 (SELECT만 했어요)
날짜 4개: 같음 3 · 다름 1 · 증분에 없음 0 · 전체에 없음 0
  order_date  결과  증분 net_paid  전체 net_paid  증분 refunded  전체 refunded  마지막 실행에서 다시 계산
  2026-12-01  다름  70,000         0              30,000         0              예
  2026-10-01  같음  100,000        100,000        0              0              아니요
  2026-10-19  같음  250,000        250,000        50,000         50,000         아니요
  2026-12-25  같음  145,000        145,000        55,000         55,000         예
볼 곳: 다름·증분에 없음인 날짜는 증분 테이블이 마지막으로 계산한 뒤 바뀌었는데 다시 계산되지 않았어요(다시 볼 기간 밖이거나, 정정 뒤 증분을 아직 안 돌림).
      그 날짜까지 다시 보려면 ./labs/session06/lab.sh incremental --lookback 23 이상, 또는 ./labs/session06/lab.sh full-refresh
```

볼 줄: `2026-12-01  다름  70,000  0`. 정정 뒤 증분을 아직 돌리지 않았습니다. `마지막 실행에서 다시 계산`이 `예`인 것은 직전 `--lookback 40` 실행이 그 줄을 계산했다는 뜻이고, 그 뒤에 원천이 바뀌었습니다.

**`./labs/session06/lab.sh s06-late-1 history`**

```text
주문 s06-late-1-o1의 주문일 2026-12-01 · 일별 Gold를 dbt 실행(snapshot)마다 (VERSION AS OF로 SELECT만 했어요)
  commit 시각(UTC)     snapshot_id          order_count  paid     refunded  net_paid
  2026-12-24 15:08:53  7522498144355458879  -            -        -         -
  2026-12-24 15:10:28  8168997600582825546  -            -        -         -
  2026-12-24 15:10:48  8349735242434226959  -            -        -         -
  2026-12-24 15:10:57  2389033043978271783  -            -        -         -
  2026-12-24 15:11:16  3498948429919505024  -            -        -         -
  2026-12-24 15:11:56  47015588031618792    1            100,000  0         100,000
  2026-12-24 15:12:15  582970081152615412   1            100,000  30,000    70,000
  2026-12-24 15:12:35  1095945046906933751  1            0        0         0
볼 곳: 위에서 아래로 시간순이에요. 같은 날짜인데 dbt를 돌릴 때마다 숫자가 달라질 수 있어요. - 줄은 그때 이 날짜 행이 없었다는 뜻이에요.
```

볼 줄: 2026-12-01 줄이 `100,000` → `70,000` → `0`으로 바뀐 세 snapshot. `-` 줄은 이 주문을 넣기 전의 dbt 실행입니다. 위쪽 다섯 줄은 1회차·4회차·5회차 demo가 돌린 dbt build입니다.

#### 2부

**`./labs/session06/lab.sh contract-break type`**

```text
계약 깨 보기 (type): 임시 복사본의 fct_payment.sql에서 amount를 문자열로 바꿈 (cast(amount as string) amount)
  바꾼 줄: select payment_id, order_id, cast(amount as string) amount, status
  계약(dbt/models/silver/_silver__models.yml)은 그대로: amount data_type bigint
dbt run --select fct_payment → Done. PASS=0 WARN=0 ERROR=1 SKIP=0 NO-OP=0 REUSED=0 TOTAL=1
  [ERROR]: in model fct_payment (models/silver/fct_payment.sql)
  Compilation Error in model fct_payment (models/silver/fct_payment.sql)
  This model has an enforced contract that failed.
  Please ensure the name, data_type, and number of columns in your contract match the columns in your model's definition.
  | column_name | definition_type | contract_type | mismatch_reason    |
  | ----------- | --------------- | ------------- | ------------------ |
  | amount      | STRING_TYPE     | BIGINT_TYPE   | data type mismatch |
lake.silver.fct_payment (SELECT만 했어요):
           snapshot_id          commit 시각(UTC)     행 수  amount 합  amount 타입
  실행 전  3894189626411038863  2026-12-24 15:12:34  7      700,000    bigint
  실행 뒤  3894189626411038863  2026-12-24 15:12:34  7      700,000    bigint
판정: 예상한 실패예요. 계약 검사에서 멈춰서 테이블을 바꾸지 않았어요(snapshot이 같아요).
볼 곳: 표의 mismatch_reason 열과, 실행 전·뒤 snapshot_id가 같은 것. 저장소 dbt/는 바꾸지 않았으니 되돌릴 것이 없어요. 정상 실행은 ./labs/session06/lab.sh contract-ok
```

볼 줄: 표의 `amount | STRING_TYPE | BIGINT_TYPE | data type mismatch`와 실행 전·뒤 `snapshot_id`가 같은 두 줄(예측 3).

**`./labs/session06/lab.sh contract-break rename`**

```text
계약 깨 보기 (rename): 임시 복사본의 fct_payment.sql에서 amount 열 이름을 amount_krw로 바꿈 (amount as amount_krw)
  바꾼 줄: select payment_id, order_id, amount as amount_krw, status
  계약(dbt/models/silver/_silver__models.yml)은 그대로: amount data_type bigint
dbt run --select fct_payment → Done. PASS=0 WARN=0 ERROR=1 SKIP=0 NO-OP=0 REUSED=0 TOTAL=1
  [ERROR]: in model fct_payment (models/silver/fct_payment.sql)
  Compilation Error in model fct_payment (models/silver/fct_payment.sql)
  This model has an enforced contract that failed.
  | column_name | definition_type | contract_type | mismatch_reason       |
  | ----------- | --------------- | ------------- | --------------------- |
  | amount      |                 | BIGINT_TYPE   | missing in definition |
  | amount_krw  | BIGINT_TYPE     |               | missing in contract   |
lake.silver.fct_payment (SELECT만 했어요):
           snapshot_id          commit 시각(UTC)     행 수  amount 합  amount 타입
  실행 전  3894189626411038863  2026-12-24 15:12:34  7      700,000    bigint
  실행 뒤  3894189626411038863  2026-12-24 15:12:34  7      700,000    bigint
판정: 예상한 실패예요. 계약 검사에서 멈춰서 테이블을 바꾸지 않았어요(snapshot이 같아요).
볼 곳: 표의 mismatch_reason 열과, 실행 전·뒤 snapshot_id가 같은 것. 저장소 dbt/는 바꾸지 않았으니 되돌릴 것이 없어요. 정상 실행은 ./labs/session06/lab.sh contract-ok
```

볼 줄: `missing in definition`(계약에는 있는데 SQL에 없음)과 `missing in contract`(SQL에는 있는데 계약에 없음) 두 줄.

**`./labs/session06/lab.sh contract-ok`**

```text
계약 지키기: 저장소 dbt/ 그대로 dbt build --select fct_payment (모델 1개와 그 테스트)
  1 of 5 OK created sql table model silver.fct_payment ........................... [OK in 0.17s]
  2 of 5 PASS not_null_fct_payment_payment_id .................................... [PASS in 0.06s]
  3 of 5 PASS relationships_fct_payment_order_id__order_id__ref_dim_order_ ....... [PASS in 0.08s]
  4 of 5 PASS unique_fct_payment_payment_id ...................................... [PASS in 0.08s]
  5 of 5 PASS relationships_fct_refund_payment_id__payment_id__ref_fct_payment_ .. [PASS in 0.08s]
→ Done. PASS=5 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=5
lake.silver.fct_payment (SELECT만 했어요):
           snapshot_id          commit 시각(UTC)     행 수  amount 합  amount 타입
  실행 전  3894189626411038863  2026-12-24 15:12:34  7      700,000    bigint
  실행 뒤  4666034504099722242  2026-12-24 15:13:08  7      700,000    bigint
판정: 계약을 통과해 테이블을 새로 만들었어요(새 snapshot). 행 수와 amount 합은 그대로예요.
```

볼 줄: `Done. PASS=5`(모델 1 + 테스트 4)와 새 `snapshot_id`. 행 수 7, `amount` 합 700,000은 그대로입니다.

**`./labs/session06/lab.sh lineage fct_payment`**

```text
계보 silver.fct_payment (dbt manifest, 실행하지 않았어요)
materialized table · role fact · 계약 enforced
상류 (이 모델이 읽는 것, 가까운 순):
  1단계  source silver.payments
하류 (이 모델을 읽는 것, 가까운 순):
  1단계  silver.fct_refund, gold.mart_order_settlement
  2단계  gold.mart_daily_settlement
계약 열 (이름 · data_type):
  payment_id string, order_id string, amount bigint, status string
테스트 4개: not_null_fct_payment_payment_id, relationships_fct_payment_order_id__order_id__ref_dim_order_, relationships_fct_refund_payment_id__payment_id__ref_fct_payment_, unique_fct_payment_payment_id
오너: dbt에는 적지 않아요. 오너·용어·열 단위 계보는 카탈로그(OpenMetadata)가 정본이에요.
볼 곳: 하류 목록이 이 모델의 열 모양을 바꾸면 영향받는 곳이에요. 계약은 그 모양을 테이블을 바꾸기 전에 지켜요.
```

볼 줄: 하류 1단계 `silver.fct_refund, gold.mart_order_settlement`와 2단계 `gold.mart_daily_settlement`. 1부의 결제 취소가 일별 줄까지 닿은 길입니다.

**공통 기대값 확인** (1부·2부를 모두 마친 뒤)

```text
Silver 점검 (SELECT만 했어요. MERGE는 하지 않았어요)
테이블    업무 키     Silver 행  키당 2행↑  삭제 표시  다음 MERGE insert / update / unchanged  Bronze 따라옴
orders    order_id    7          0          0          0 / 0 / 7                               예
payments  payment_id  7          0          0          0 / 0 / 7                               예
refunds   refund_id   7          0          1          0 / 0 / 7                               예
볼 곳: 키당 2행↑는 0이어야 해요. MERGE 직후라면 insert·update가 0이고 Bronze 따라옴이 예예요.

모든 주문의 Gold를 Silver 현재 상태로 다시 계산해 대조했어요 (SELECT만 했어요)
주문 7건: 같음 7 · 다름 0 · Gold에 없음 0 · Silver에 없음 0
볼 곳: 같음만 있으면 Gold가 지금 Silver와 맞아요. Gold에 없음은 Silver 갱신 뒤 dbt build를 아직 안 돌린 주문이에요.
```

볼 줄: 4회차 `키당 2행↑` 0, 5회차 `다름 0`. 이어서 `./labs/session05/lab.sh dag`는 `source 3개 · 모델 5개 · 테스트 15개`, `./labs/session05/lab.sh test`는 `Done. PASS=15 WARN=0 ERROR=0 SKIP=0`, `./labs/session05/lab.sh rule`은 `PASS=1`로 5회차와 같습니다. 증분 모델은 공통 프로젝트에 들어가지 않았습니다.


### 시나리오 — 2026-12-01 일별 Gold와 증분 테이블 (실제 값)

위 순서대로 실행했을 때 2026-12-01 줄이 단계마다 어떻게 바뀌었는지입니다. 일별 Gold(전체 계산)는 dbt build마다, 증분 테이블은 `incremental`·`full-refresh`를 칠 때만 바뀝니다.

| 단계 | 명령 | 원천 | 일별 Gold 2026-12-01 (paid / refunded / net_paid) | 증분 테이블 2026-12-01 | 대조 |
|---|---|---|---|---|---|
| 2 | `incremental` (처음) | — | 없음 | 없음 | 같음 3 |
| 3 | `s06-late-1 order` | 주문 2026-12-01, 결제 100,000 | 100,000 / 0 / 100,000 | 없음 | — |
| 4 | `incremental` | — | 그대로 | **없음**(다시 볼 기간 밖) | 증분에 없음 1 |
| 5 | `full-refresh` | — | 그대로 | 100,000 / 0 / 100,000 | 같음 4 |
| 6 | `s06-late-1 refund` | 환불 30,000 | 100,000 / **30,000** / **70,000** | 그대로 | — |
| 7 | `incremental` | — | 그대로 | **100,000 / 0 / 100,000** | 다름 1 |
| 8 | `incremental --lookback 40` | — | 그대로 | 100,000 / 30,000 / 70,000 | 같음 4 |
| 9 | `s06-late-1 cancel` | 결제 status cancelled | **0 / 0 / 0** | 그대로 | — |
| 10 | `compare` | — | 그대로 | 100,000 / 30,000 / 70,000 | 다름 1 |
| 11 | `full-refresh` | — | 그대로 | 0 / 0 / 0 | 같음 4 |

- 어느 단계에서도 dbt는 실패하지 않았습니다(`dbt build`는 매번 `PASS=20`, 증분 실행은 매번 `PASS=1`). 증분 테이블이 틀린 것은 대조로만 보였습니다.
- 증분 실행(MERGE) 두 번은 snapshot이 앞 snapshot에 이어 붙었습니다(`parent_id` 있음, 추가 4행·삭제 4행). 다시 계산한 날짜는 1\~2개였지만, 행 4개가 파일 하나에 있어 파일 전체를 다시 썼습니다(7회차). `full-refresh` 뒤에는 snapshot이 1개만 남았습니다(`parent_id` 없음).
- 끝난 뒤 Explorer `6회차 · 2부 · 계보를 데이터로`의 값: `s06-late-1-p1`이 `silver_status` cancelled, `core_amount` 100,000, `order_paid` 0, `daily_paid` 0.

### 자주 하는 실수와 나오는 안내

틀리게 쳐도 데이터는 바뀌지 않습니다. 안내에 나온 명령을 저장소 폴더 맨 위에서 다시 칩니다.

| 친 것 | 나오는 안내 (실제 출력) | 다시 칠 명령 |
|---|---|---|
| `scripts` 폴더 안에서 `./lab.sh incremental` | `scripts/lab.sh는 Docker Compose 래퍼라서 incremental 같은 회차 실습 명령을 받지 않습니다.` 다음 줄들에 `6회차 실습은 저장소 맨 위 폴더에서: ./labs/session06/lab.sh incremental` | `cd ..` 뒤 `./labs/session06/lab.sh incremental` |
| `./labs/session06/lab.sh order s06-late-1` | `키를 먼저, 할 일을 뒤에 써요. 예: ./labs/session06/lab.sh s06-late-1 order` | `./labs/session06/lab.sh s06-late-1 order` |
| `./labs/session06/lab.sh s06-late-1-o1 trace` | `'s06-late-1-o1'는 행 하나의 키예요. 끝의 o1를 뗀 앞부분만 넣어요.` | `./labs/session06/lab.sh s06-late-1 trace` |
| `./labs/session06/lab.sh s06-late-1 order` (두 번째) | `s06-late-1 키는 이미 있어요. 다른 키로 넣어요. 예: ./labs/session06/lab.sh s06-late-1-2 order` | `./labs/session06/lab.sh s06-late-2 order` |
| `./labs/session06/lab.sh s06-late-1 refund` (두 번째) | `s06-late-1-r1 환불은 이미 넣었어요. 새 키로 처음부터 해요.` | 새 키로 `order`부터 |
| `./labs/session06/lab.sh s06-late-9 refund` (order 전) | `s06-late-9-o1이 원천에 없어요. 먼저 ./labs/session06/lab.sh s06-late-9 order` | 안내의 `order` |
| `./labs/session06/lab.sh incremental 40` | `incremental 뒤에는 아무것도 없거나 --lookback 일수만 와요. 예: ./labs/session06/lab.sh incremental --lookback 40` | `./labs/session06/lab.sh incremental --lookback 40` |
| `./labs/session06/lab.sh contract-break` | `contract-break 뒤에는 type 또는 rename을 넣어요.` | `./labs/session06/lab.sh contract-break type` |
| `./labs/session06/lab.sh lineage lake.silver.payments` | `'lake.silver.payments'은 dbt 모델이 아니에요. 모델: dim_order fct_payment fct_refund mart_order_settlement mart_daily_settlement` | `./labs/session06/lab.sh lineage fct_payment` |
| `./labs/session06/lab.sh lake.gold.mart_daily_settlement` | `'lake.gold.mart_daily_settlement'는 할 일도 키도 아니에요. 키는 s06-late-1처럼 …` 다음에 사용법 | 사용법에서 할 일을 고름 |

`./labs/session06/lab.sh lineage lake.gold.mart_daily_settlement`처럼 모델 앞에 `lake.gold.`를 붙이면 떼고 실행합니다. `cd labs/session06` 안에서 `./lab.sh compare`를 쳐도 도구가 저장소 맨 위로 옮겨 가서 실행하지만, 다른 회차 도구와 헷갈리지 않게 맨 위에서 칩니다.

**한국 시각 0시\~9시에 실행하면** 다시 볼 기간의 "오늘"이 하루 늦습니다. Spark의 `current_date()`는 UTC 날짜이고 주문일(`order_date`)은 서울 날짜라서, 이 시간대에는 오늘 주문일이 UTC 오늘보다 하루 앞서 `days_ago`가 `-1`로 나옵니다(격리 실측 00:11 KST, 주문일 2026-12-25, UTC 날짜 2026-12-24). 다시 볼 기간 안에 들어가므로 결과는 같지만, 안내 줄의 `다시 본 기간 2026-12-21 이후`는 UTC 기준입니다.

인자 없이 `./labs/session06/lab.sh`만 치면 1부·2부 사용법이 나옵니다.

### 도구가 바꾸는 것

| 명령 | 바꾸는 것 | 바꾸지 않는 것 |
|---|---|---|
| `./labs/session06/lab.sh <키> order`·`refund`·`cancel` | 원천에 새 `s06-` 키의 주문·결제·환불 행(넣기·결제 상태 정정), 이어서 Silver 갱신과 `dbt build`(5회차 demo.sh와 같은 공통 갱신) | 다른 키의 행, 저장소 `dbt/` |
| `./labs/session06/lab.sh incremental`·`full-refresh` | 실습 테이블 `lake.session06.daily_settlement_incremental` 하나 | 공통 Silver·Gold, 저장소 `dbt/`(임시 복사본에서 실행) |
| `./labs/session06/lab.sh contract-break type`·`rename` | 없음(임시 복사본에서 실패) | `lake.silver.fct_payment`, 저장소 `dbt/` |
| `./labs/session06/lab.sh contract-ok` | `lake.silver.fct_payment`를 같은 행으로 다시 만듦(새 snapshot) | 다른 모델, 저장소 `dbt/` |
| `trace`·`history`·`compare`·`lineage` | 없음(조회만) | — |

주문 시각은 2026-12-01로 고정이라, 같은 환경에서 키를 바꿔 여러 번 실행하면 2026-12-01 줄에 주문이 쌓입니다(`order_count` 2, 3, …). 전후 비교의 **차이** 열은 매번 같습니다. 끝나면 저장소 폴더 맨 위에서 `./scripts/stop.sh`로 데이터를 유지한 채 중지합니다.

## 7회차 예고

7회차에는 오늘 본 MERGE와 dbt 실행이 남긴 파일과 snapshot을 정리합니다. 작은 파일이 쌓이는 이유, 파일 재작성(compaction), snapshot 만료(expire)와 그때 time travel로 돌아갈 수 없게 되는 것, 파티션을 전후로 측정합니다. 오늘 `history`로 본 "지난 snapshot의 숫자"가 만료 뒤에 어떻게 되는지도 확인합니다.

## 참고 문서

- [dbt — Incremental models](https://docs.getdbt.com/docs/build/incremental-models): `is_incremental()`, `unique_key`, `--full-refresh`
- [dbt — Incremental strategy](https://docs.getdbt.com/docs/build/incremental-strategy): `merge`와 어댑터별 지원
- [dbt — Apache Spark configurations](https://docs.getdbt.com/reference/resource-configs/spark-configs): Iceberg의 `incremental_strategy`
- [dbt — Project variables](https://docs.getdbt.com/docs/build/project-variables): `var()`와 `--vars`
- [dbt — Model contracts](https://docs.getdbt.com/docs/mesh/govern/model-contracts): `contract: {enforced: true}`, `data_type`, 실패 시점
- [dbt — Node selection syntax](https://docs.getdbt.com/reference/node-selection/syntax): `+model`·`model+`로 상류·하류 고르기
- [Iceberg 1.10 — Spark queries: Time travel](https://iceberg.apache.org/docs/1.10.0/spark-queries/#time-travel): `VERSION AS OF`
- [Iceberg 1.10 — Spark writes: MERGE INTO](https://iceberg.apache.org/docs/1.10.0/spark-writes/#merge-into)
- [OpenMetadata — dbt 연동](https://docs.open-metadata.org/v2.0.x/connectors/database/dbt): dbt manifest로 설명·테스트 결과·열 단위 계보 올리기
- [dbt 기반 거버넌스 (이 저장소)](../../docs/governance.md): 계약·OpenMetadata 선택 구성

## 데이터 흐름

![데이터 흐름](../../docs/diagrams/01-data-flow.png)

그림 설명과 편집 원본은 [그림 안내](../../docs/diagrams/README.md)에 있습니다.
