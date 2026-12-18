# 2회차 — PostgreSQL의 변경이 Kafka 이벤트가 되기까지

**목표: 이벤트 한 건을 읽고 출처를 설명한다.** PostgreSQL WAL에서 Debezium을 거쳐 Kafka에 들어온 이벤트의 key·before/after·op·LSN·시각을 해석하고, Bronze에 남은 원문과 Kafka 위치(topic·partition·offset)를 연결합니다.

## 수업 형식

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다. 1부 개념 → 휴식 → 2부 Explorer 대조 → 예측·질의 순서로 진행합니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 학생은 결과를 보기 전에 먼저 예측하고, 화면의 실제 결과와 대조합니다.
- 수업 중에는 Docker를 띄우지 않고 파일도 제출하지 않습니다. 관찰 메모는 선택입니다.
- 오늘은 새 데이터를 넣지 않습니다. 1회차에 만든 세 사례와 환경을 처음 띄울 때 들어온 초기 snapshot을 읽습니다.

## 수업 전 준비

1. 저장소 폴더에서 최신 자료를 받습니다.

   ```bash
   git pull --ff-only
   ```

2. [`sql/student-worksheet.sql`](sql/student-worksheet.sql)을 편집기에 열어 둡니다. 수업 중에는 이 파일 하나만 씁니다. PostgreSQL과 Spark SQL이 섞여 있으므로 파일 전체를 한 번에 실행하지 않습니다.

## 1부 · 개념

### 오늘 보는 구간

1회차에는 환불 한 건이 원천·Bronze·Silver·Gold에서 어떻게 보이는지 결과를 먼저 봤습니다. 오늘은 그 앞 구간, PostgreSQL → Debezium → Kafka를 봅니다.

| 단계 | 일어나는 일 | 이 저장소에서 확인할 곳 |
|---|---|---|
| 1. 커밋 | 변경이 WAL에 기록됩니다. | [`compose.yaml`](../../compose.yaml)의 `source-db` |
| 2. 발행 범위 | publication이 내보낼 테이블과 변경 종류를 정합니다. | [`sql/01-source.sql`](../../sql/01-source.sql) |
| 3. 읽기 | Debezium이 replication slot으로 WAL을 순서대로 읽습니다. | [`scripts/configure.py`](../../scripts/configure.py) |
| 4. 이벤트 | 행 변경 하나가 JSON 이벤트 하나가 되어 테이블별 토픽에 들어갑니다. | Kafka 토픽 `cdc.public.*` |
| 5. 저장 | Flink가 Kafka value 원문과 위치를 Bronze에 append합니다(3회차). | [`flink/ingest.sql.template`](../../flink/ingest.sql.template) |

### WAL과 logical decoding

- WAL(Write-Ahead Log)은 PostgreSQL이 데이터 파일을 바꾸기 전에 먼저 쓰는 로그입니다. 원래 목적은 장애 복구와 복제이며 CDC 전용 로그가 아닙니다.
- logical decoding은 WAL의 물리적인 변경 기록을 "어느 테이블의 어느 행이 어떻게 바뀌었다"는 논리 변경으로 풀어 주는 기능입니다. `wal_level=logical`이어야 켜집니다.
- 이 환경은 `source-db`를 `wal_level=logical`, `max_replication_slots=10`, `max_wal_senders=10`으로 띄웁니다.
- 디코딩 플러그인은 PostgreSQL에 내장된 `pgoutput`을 씁니다(`plugin.name=pgoutput`).
- 커밋된 변경만 전달됩니다. 롤백한 트랜잭션은 이벤트가 되지 않습니다.

### publication — 무엇을 내보낼지

publication은 발행할 테이블과 변경 종류(INSERT·UPDATE·DELETE·TRUNCATE)의 목록입니다. 데이터를 보관하는 큐가 아닙니다.

```sql
-- sql/01-source.sql
CREATE PUBLICATION cdc_lab FOR TABLE orders, payments, refunds;
```

- 이 환경의 publication 이름은 `cdc_lab`이고 세 테이블만 포함합니다.
- 커넥터는 `publication.autocreate.mode=disabled`입니다. Debezium이 publication을 만들지 않고, 원천 DB에 미리 만들어 둔 것을 씁니다.
- 테이블은 두 곳에 모두 있어야 수집됩니다. publication(DB가 내보내는 범위)과 커넥터의 `table.include.list`(Debezium이 받는 범위)입니다.

### replication slot — 어디까지 읽었는지

replication slot은 소비자 하나가 WAL을 어디까지 확인했는지 원천 DB가 기억하는 자리입니다. 이 환경의 slot 이름도 `cdc_lab`입니다(`slot.name=cdc_lab`). publication과 이름이 같지만 역할이 다릅니다.

| 컬럼 (`pg_replication_slots`) | 뜻 |
|---|---|
| `active` | 지금 이 slot에 연결된 소비자가 있는지 |
| `confirmed_flush_lsn` | 소비자가 "여기까지 받았다"고 확인한 WAL 위치 |
| `restart_lsn` | 이 slot 때문에 원천 DB가 지우지 못하고 보관하는 가장 오래된 WAL 위치 |

- slot은 소비자가 멈춰 있어도 남습니다. 그동안 원천 DB는 `restart_lsn` 이후의 WAL을 지우지 못합니다. 커넥터가 오래 멈추면 원천 DB 디스크가 찹니다. CDC의 운영 비용이 원천 DB 쪽에 생기는 지점입니다.
- `active = true`는 연결 상태일 뿐입니다. Kafka 전달이나 Bronze 저장이 끝났다는 뜻이 아닙니다.
- 커넥터의 `heartbeat.interval.ms=10000`은 수집 대상 테이블에 변경이 없어도 커넥터가 읽은 위치를 10초마다 갱신하게 합니다. 변경이 드문 DB에서 slot이 WAL을 계속 붙잡는 것을 줄입니다.

### LSN — WAL 안의 위치

LSN(Log Sequence Number)은 WAL 안의 바이트 위치입니다. 시각이 아니며, 원천 DB 한 곳 안에서만 순서 비교에 씁니다.

- PostgreSQL은 `0/1A2B3C8`처럼 16진수 두 부분으로 표기합니다.
- Debezium 이벤트의 `source.lsn`은 같은 위치를 10진수 하나로 담습니다.
- 워크시트 [B]의 `pg_current_wal_lsn() - '0/0'::pg_lsn`으로 두 표기를 맞춰 볼 수 있습니다.

### replica identity — before에 무엇이 담기는지

`REPLICA IDENTITY`는 UPDATE·DELETE 때 "바뀌기 전 행"을 WAL에 얼마나 남길지 정하는 테이블 설정입니다. Debezium은 WAL에 없는 값을 만들어 낼 수 없습니다.

| 설정 | UPDATE의 before | DELETE의 before |
|---|---|---|
| `DEFAULT` (PostgreSQL 기본값) | PK가 바뀌지 않으면 비어 있습니다. | PK 컬럼만 실제 값입니다. |
| `FULL` (이 예제) | 바뀌기 전 행 전체 | 삭제 직전 행 전체 |

```sql
-- sql/01-source.sql
ALTER TABLE refunds REPLICA IDENTITY FULL;
```

- 1회차에 UPDATE의 `before.amount=20000`, DELETE의 `before.amount=30000`을 볼 수 있었던 이유가 이 설정입니다.
- `FULL`은 변경마다 이전 행 전체를 WAL에 쓰므로 WAL 양이 늘어납니다. 이전 값이 필요한 테이블에만 고릅니다.
- INSERT는 설정과 무관하게 before가 null입니다.

### Debezium 커넥터 설정

커넥터 이름은 `source-postgres`이고, [`scripts/configure.py`](../../scripts/configure.py)가 등록합니다.

| 설정 | 값 | 뜻 |
|---|---|---|
| `plugin.name` | `pgoutput` | WAL을 풀어 주는 디코딩 플러그인 |
| `slot.name` | `cdc_lab` | 읽은 위치를 기억하는 slot |
| `publication.name` | `cdc_lab` | 받아 올 publication |
| `table.include.list` | `public.orders,public.payments,public.refunds` | 커넥터가 수집하는 테이블 |
| `topic.prefix` | `cdc` | 토픽 이름 = `cdc.<스키마>.<테이블>` → `cdc.public.refunds` |
| `snapshot.mode` | `initial` | 처음 한 번 기존 행을 읽고, 이후 변경을 이어서 읽음 |
| `tombstones.on.delete` | `true` | DELETE 뒤에 tombstone을 한 건 더 보냄 |
| `key.converter` / `value.converter` | `JsonConverter`, `schemas.enable=false` | key와 value를 스키마 없는 JSON으로 직렬화 |

세 토픽은 [`scripts/bootstrap.sh`](../../scripts/bootstrap.sh)가 파티션 1개로 만듭니다. 그래서 오늘 보는 `partition_id`는 모두 0입니다.

### 초기 snapshot — op=r

커넥터를 처음 등록하면 WAL에는 "등록 이전에 이미 있던 행"의 기록이 없을 수 있습니다. `snapshot.mode=initial`은 이 틈을 메웁니다.

1. 커넥터에 저장된 진행 위치가 없으면, 수집 대상 테이블의 현재 행을 한 번 읽어 **op=r**(read) 이벤트로 보냅니다.
2. snapshot이 끝나면 그 시점의 WAL 위치부터 변경을 읽어 **c·u·d** 이벤트로 보냅니다.
3. 진행 위치가 저장된 뒤에는 커넥터를 다시 시작해도 snapshot을 반복하지 않습니다.

- op=r은 "이 행이 그때 존재했다"는 사실입니다. 언제 INSERT됐는지는 알려 주지 않습니다. before는 null이고 after에 행이 담깁니다.
- 이 환경의 원천 DB는 주문 `O-001`과 결제 `P-001`(100,000원) 두 행을 가지고 시작합니다([`sql/01-source.sql`](../../sql/01-source.sql)). 환불은 없습니다.
- `source.snapshot` 필드로 snapshot에서 온 이벤트인지 구분합니다. snapshot 이벤트는 `first`(첫 행)·`true`(중간 행)·`last`(마지막 행) 중 하나이고, 변경 이벤트(c·u·d)는 `false`입니다.
- 이 환경에서는 `orders`의 `O-001`이 `first`, `payments`의 `P-001`이 `last`로 들어왔습니다. snapshot 전체에서 읽은 행이 둘뿐이라 `true`인 행은 없습니다.

### 이벤트 한 건 읽기 — key와 value

Kafka 메시지는 key와 value로 나뉩니다. 아래는 환불 정정(UPDATE) 한 건을 주요 필드만 줄인 예시입니다. 숫자는 설명용입니다.

```jsonc
// key
{"refund_id": "s01-demo-d-r1"}

// value
{
  "before": {"refund_id": "s01-demo-d-r1", "payment_id": "s01-demo-d-p1", "amount": 20000, "status": "success"},
  "after":  {"refund_id": "s01-demo-d-r1", "payment_id": "s01-demo-d-p1", "amount": 30000, "status": "success"},
  "source": {"db": "app", "schema": "public", "table": "refunds", "snapshot": "false",
             "txId": 771, "lsn": 27000302, "ts_ms": 1797000120000},
  "op": "u",
  "ts_ms": 1797000120120
}
```

| 필드 | 뜻 | 읽는 법 |
|---|---|---|
| key | 원천 PK | 같은 행의 변경은 같은 key를 가집니다. 같은 key는 같은 파티션으로 가므로 한 행의 변경 순서가 지켜집니다. |
| `op` | 변경 종류 | `r` snapshot, `c` INSERT, `u` UPDATE, `d` DELETE |
| `before` | 바뀌기 전 행 | c·r은 null. u·d는 replica identity에 따라 달라집니다. |
| `after` | 바뀐 뒤 행 | d는 null |
| `source.lsn` | 이 변경의 WAL 위치 | 원천 DB 안에서의 순서. 4회차 Silver가 버전 비교에 씁니다. |
| `source.txId` | 원천 트랜잭션 ID | 한 트랜잭션의 변경은 토픽이 달라도 같은 값입니다. |
| `source.ts_ms` | 원천 DB에서 변경이 일어난 시각(ms) | snapshot 이벤트에서는 snapshot을 읽은 시각입니다. |
| `ts_ms` | Debezium이 이벤트를 처리한 시각(ms) | `ts_ms − source.ts_ms`가 원천 → Debezium 구간의 지연입니다. |

- 금액 `amount`(bigint)는 JSON 숫자로, 주문 시각 `ordered_at`(timestamptz)은 UTC 기준 ISO 문자열로 담깁니다.
- DELETE는 after가 null이므로 PK와 직전 값을 before에서 읽습니다.

### DELETE 한 번, 메시지 두 건 — 삭제 이벤트와 tombstone

1. **삭제 이벤트:** key=PK, value는 `op=d`, before=삭제 직전 행, after=null인 JSON입니다.
2. **tombstone:** key=같은 PK, **value 자체가 null**입니다. Kafka의 로그 컴팩션이 이 key의 이전 레코드를 정리해도 된다는 표시입니다(`tombstones.on.delete=true`).

삭제 이벤트 안의 `"after": null`과, value가 통째로 없는 tombstone은 다릅니다. Flink 적재 SQL의 `WHERE payload IS NOT NULL`이 tombstone을 제외하므로 Bronze에는 삭제 이벤트까지만 남습니다. tombstone이 차지한 Kafka offset은 Bronze에 없습니다.

### 식별자 세 가지를 섞지 않는다

| 식별자 | 무엇을 가리키나 | 비교할 수 있는 범위 |
|---|---|---|
| PK (`refund_id`) | 업무 대상 한 건 | 같은 행의 변경을 묶음 |
| `source.lsn` | PostgreSQL WAL 위치 | 원천 DB 한 곳 안의 순서 |
| topic·partition·offset | Kafka에 저장된 메시지 한 건 | 같은 토픽·파티션 안의 순서 |

- 같은 PK의 c·u·d가 서로 다른 offset에 있는 것은 정상 이력입니다.
- 같은 topic·partition·offset이 Bronze에 두 번 있으면 중복 저장입니다.
- 같은 PK의 같은 `source.lsn`이 서로 다른 offset에 있으면 같은 변경이 다시 전달된 것입니다. 걸러 내는 일은 4회차 Silver가 맡습니다.
- 서로 다른 토픽의 offset 숫자는 크기를 비교하지 않습니다.

### Kafka 메시지와 Bronze 행의 연결

Bronze 한 행은 Kafka 메시지 한 건입니다. 세 Bronze 테이블의 컬럼은 같습니다.

| Bronze 컬럼 | 출처 |
|---|---|
| `payload` | Kafka value 원문(JSON 문자열). 파싱하지 않고 그대로 저장합니다. |
| `topic` | Kafka 토픽 이름 |
| `partition_id` | Kafka 파티션 번호 |
| `kafka_offset` | 파티션 안의 offset |
| `kafka_ts` | Kafka 레코드의 timestamp |
| `ingested_at` | Flink가 이 행을 쓴 시각 |

Kafka key는 Bronze 컬럼으로 저장하지 않습니다. PK는 `payload`의 before·after에서 꺼냅니다.

## 2부 · Explorer 대조

조회마다 **예측 → 실행 → 대조** 순서로 진행합니다. 예측은 워크시트 [C]와 [D]의 예측 칸에 적습니다. 조회에 쓰는 사례는 1회차의 `s01-demo-c`(생성만), `s01-demo-u`(생성 → 정정), `s01-demo-d`(생성 → 정정 → 철회)입니다.

### 설정을 먼저 읽는다 — 워크시트 [A]·[B]

워크시트 [A]의 여섯 질문은 저장소 파일에서 답을 찾습니다. [B]는 원천 PostgreSQL에서 같은 설정을 조회하는 SQL입니다. Explorer는 Spark SQL만 실행하므로 [B]는 강사가 원천 DB에서 실행해 보여 줍니다.

### 초기 snapshot 찾기 — 워크시트 [C]-5, [D]-4

먼저 예측합니다. 원천에 `O-001`·`P-001`만 있던 상태에서 커넥터를 처음 등록했다면 op=r은 토픽별로 몇 건일까요?

1. `2회차 · Bronze 토픽별 op 분포 · r/c/u/d`로 세 토픽의 op별 건수를 봅니다.
2. `2회차 · 초기 snapshot op=r 원문 · 준비 데이터`로 op=r 원문의 before·after와 `source.snapshot`을 봅니다.

볼 점은 r이 어느 토픽에 있고 어느 토픽에 없는지, r의 before가 무엇인지, 그 뒤에 들어온 c와 무엇으로 구분하는지입니다.

### 이벤트 원문 읽기 — 워크시트 [C]-1·7, [D]-2

`2회차 · 철회 사례 이벤트 원문 · op·before/after·ts_ms`를 실행하기 전에 c·u·d 각각의 before와 after를 적습니다.

- before·after에 행 전체가 담긴 것을 확인하고, replica identity 설정과 연결합니다.
- `source_ts_ms`와 `ts_ms`를 비교합니다. `capture_delay_ms`는 원천 변경부터 Debezium 처리까지 걸린 시간입니다. Bronze까지의 지연은 3회차에 따로 잽니다.

### 수집 위치 읽기 — 워크시트 [D]-3

`2회차 · 철회 사례 수집 위치 · topic·partition·offset·LSN`으로 같은 세 이벤트의 Kafka 위치를 봅니다.

- `partition_id`가 모두 같은 이유를 토픽 설정에서 찾습니다.
- `kafka_offset`과 `source_lsn`이 함께 커지는지 봅니다.
- 세 변경은 각각 따로 커밋했습니다. `source_tx_id`가 같은지 다른지 예측합니다.
- `kafka_ts`(Kafka에 들어온 시각)와 `ingested_at`(Bronze에 쓴 시각)의 순서를 봅니다.

### 한 트랜잭션, 두 토픽 — 워크시트 [C]-6

주문 `s01-demo-d-o1`과 결제 `s01-demo-d-p1`은 한 트랜잭션으로 INSERT했습니다([`01-payment.sql`](../session01/sql/01-payment.sql)). `2회차 · 한 트랜잭션 두 토픽 · 주문·결제의 txId·LSN`을 실행하기 전에 두 이벤트에서 같을 값과 다를 값을 고릅니다.

테이블마다 토픽이 다르므로 Kafka는 "두 이벤트가 한 트랜잭션"이라는 것을 offset으로 알려 주지 않습니다. 그 정보는 `payload` 안의 `source.txId`와 `source.lsn`에 있습니다.

### 삭제 이벤트를 놓치는 조회 — 워크시트 [D]-1

`2회차 · after만 조건으로 찾으면 · 삭제 이력 누락`은 `after.refund_id`만 조건으로 씁니다. 몇 행이 나올지 예측한 뒤 실행하고, 워크시트에 고친 조회를 씁니다.

결과가 두 행이라고 해서 삭제 이벤트가 유실된 것은 아닙니다. 조회 조건이 after가 null인 이벤트를 걸러 낸 것입니다. 수집 누락을 의심하기 전에 조회 조건부터 확인합니다.

### 이벤트 한 건 해석 — 워크시트 [D]-5, `event_parser.py`

`2회차 · 이벤트 한 건 해석 · PK와 금액을 읽는 자리`는 op에 따라 PK와 금액을 before·after 중 어디에서 읽는지를 SQL로 표현합니다. 같은 규칙을 Python 함수로 쓴 것이 [`event_parser.py`](event_parser.py)입니다.

`parse_event(raw_key, raw_value, metadata)`는 메시지 한 건을 받아 `change`·`tombstone`·`invalid` 중 하나로 분류합니다. Docker·DB·Kafka 없이 Python 3만 있으면 실행됩니다. 수업에서는 강사가 실행하고, 원하면 각자 노트북에서 실행해 봅니다.

```bash
python3 labs/session02/event_parser.py          # 요약 표
python3 labs/session02/event_parser.py --json   # 전체 결과
```

입력은 [`fixtures/events.jsonl`](fixtures/events.jsonl)의 고정 예시 8건입니다. 실행하기 전에 `kind`와 금액을 예측합니다.

| 입력 | 예측할 것 |
|---|---|
| `r`, `c`, `u` | PK와 금액을 after에서 읽습니다. |
| `d` | after가 null입니다. PK와 금액(30000)을 before에서 읽습니다. |
| `wire-tombstone` | value가 없습니다(null). `tombstone`으로 분류합니다. |
| `json-null` | value가 문자열 `null`입니다. tombstone이 아니라 `invalid_json_null`입니다. |
| `malformed-json` | 깨진 JSON입니다. 정상 행으로 바꾸지 않고 `invalid_value_json`으로 알립니다. |
| `invalid-key-type` | key가 객체가 아닙니다. `invalid_key_type`입니다. |

- fixture는 해석 규칙을 확인하는 고정 입력입니다. fixture가 통과했다고 실제 수집이 검증된 것은 아닙니다.
- Bronze에는 key와 tombstone이 없으므로 이 두 가지는 Explorer로 볼 수 없습니다. 파서 fixture와 복습의 Kafka 조회로 확인합니다.
- 이 조회와 파서는 이벤트 한 건씩의 해석입니다. 키별 최신 상태를 만드는 일은 4회차에 다룹니다.

### tombstone이 지나간 자리 — 워크시트 [C]-3·4, [D]-6

Bronze에는 tombstone이 없지만 흔적은 남습니다. `2회차 · 삭제 이벤트 다음 offset · tombstone 자리`는 op=d 이벤트마다 바로 다음 offset이 Bronze에 있는지 셉니다. `2회차 · 토픽별 offset 범위와 Bronze 행 수`는 토픽마다 Bronze 행 수와 offset 범위를 비교합니다.

- `next_offset_rows_in_bronze`가 0이면 그 offset의 메시지는 Bronze에 저장되지 않은 것입니다.
- Bronze만으로는 그 메시지가 tombstone이었다고 증명할 수 없습니다. Kafka에서 같은 offset의 value가 null인지 봐야 합니다(복습의 `kafka` 조회).
- `bronze_rows`와 `distinct_positions`가 같으면 같은 Kafka 위치가 두 번 저장되지 않은 것입니다.
- 그래서 Kafka 메시지 수와 Bronze 행 수를 그대로 비교하지 않습니다.

### 어느 구간부터 볼까 — 워크시트 [E]

| 관찰 | 먼저 확인할 것 |
|---|---|
| 원천은 바뀌었는데 Kafka에 그 키가 없음 | 커밋 여부, publication과 `table.include.list`, 커넥터 상태, slot의 `confirmed_flush_lsn` |
| Kafka에 있고 Bronze에 없음 | Flink 토픽 패턴, checkpoint, Iceberg 커밋(3회차) |
| Bronze에서 c·u만 조회됨 | 조회 조건이 after에만 걸려 있는지 |
| Kafka 메시지 수 > Bronze 행 수 | 차이가 tombstone 수와 같은지 |
| slot `active`, 커넥터 RUNNING | 상태 표시일 뿐입니다. 특정 키의 이벤트가 도착했는지는 데이터로 확인합니다. |

오늘 본 조회는 세 사례와 초기 snapshot에 대한 대조입니다. 전체 데이터의 무누락이나 장애 복구 보장으로 넓혀 해석하지 않습니다.

## Explorer `2회차 · …` 예제

Explorer의 **SQL** 탭 예제 목록에 아래 9개가 있습니다. 모두 Bronze 테이블만 조회합니다.

| 예제 | 보는 것 |
|---|---|
| `2회차 · Bronze 토픽별 op 분포 · r/c/u/d` | 세 토픽의 op별 이벤트 수. r이 있는 토픽과 없는 토픽 |
| `2회차 · 초기 snapshot op=r 원문 · 준비 데이터` | op=r 이벤트의 `source.snapshot`, before·after 원문, offset |
| `2회차 · 철회 사례 이벤트 원문 · op·before/after·ts_ms` | 환불 `s01-demo-d-r1`의 c·u·d 원문과 `source.ts_ms`·`ts_ms` |
| `2회차 · 철회 사례 수집 위치 · topic·partition·offset·LSN` | 같은 세 이벤트의 Kafka 위치, `source.lsn`, `source.txId`, `kafka_ts`·`ingested_at` |
| `2회차 · after만 조건으로 찾으면 · 삭제 이력 누락` | after에만 건 조건이 삭제 이벤트를 놓치는 모습 |
| `2회차 · 이벤트 한 건 해석 · PK와 금액을 읽는 자리` | 세 사례 이벤트마다 PK와 금액을 before·after 중 어디에서 읽는지 |
| `2회차 · 한 트랜잭션 두 토픽 · 주문·결제의 txId·LSN` | 한 트랜잭션의 두 이벤트가 토픽별로 가진 offset·txId·LSN |
| `2회차 · 삭제 이벤트 다음 offset · tombstone 자리` | op=d 다음 offset이 Bronze에 있는지 |
| `2회차 · 토픽별 offset 범위와 Bronze 행 수` | 토픽별 Bronze 행 수, 서로 다른 Kafka 위치 수, offset 범위 |

## 수업 후 복습

각자의 Docker 환경에서 오늘 본 설정과 이벤트를 직접 확인합니다. 환경 요건은 [저장소 README](../../README.md#개인-환경에서-실행하기)를 봅니다.

```bash
git pull --ff-only
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build    # 이미 준비한 환경은 --no-build
./labs/session01/demo.sh          # 세 사례가 없을 때만 새로 만듭니다
```

1. [Explorer 안내](../../tools/explorer/README.md)에 따라 Explorer를 켜고, **SQL** 탭에서 `2회차 · …` 예제를 차례로 실행합니다. 실행 전에 워크시트 예측 칸을 먼저 채웁니다.
2. 원천 DB와 커넥터의 설정을 조회합니다. 워크시트 [A]·[B]의 답과 대조합니다.

   ```bash
   ./labs/session02/lab.sh source-config   # wal_level, publication, replica identity, slot
   ./labs/session02/lab.sh connector       # 커넥터 설정(비밀번호 제외)과 상태
   ```

3. 철회 사례 한 건을 원천 → Kafka → Bronze 순서로 따라갑니다.

   ```bash
   ./labs/session02/lab.sh s01-demo-d source-rows   # 원천 현재 행
   ./labs/session02/lab.sh s01-demo-d kafka         # Kafka 메시지: key, op, tombstone 여부
   ./labs/session02/lab.sh s01-demo-d parse         # 같은 메시지를 event_parser.py로 해석
   ./labs/session02/lab.sh s01-demo-d bronze        # Bronze에 남은 이력
   ```

   Kafka 메시지 수와 Bronze 행 수가 왜 다른지, tombstone의 offset이 Explorer에서 본 `next_offset`과 같은지 확인합니다.

4. 파서 fixture를 실행하고 예측과 대조합니다.

   ```bash
   ./labs/session02/lab.sh fixtures
   ```

5. 워크시트 [A]\~[E]를 작성하고 예측과 실제 결과가 달랐던 점, 남은 질문을 정리합니다. 과제 형식과 기한은 Discord 공지를 따릅니다.

`./labs/session02/lab.sh`는 조회만 합니다. 데이터를 넣거나 커넥터·slot·offset을 바꾸지 않고, Kafka도 consumer group 없이 읽어 Flink의 읽기 위치에 영향을 주지 않습니다.

Kafka 토픽은 보존 기간을 따로 설정하지 않았으므로 Kafka 기본값(7일)을 따릅니다. 오래전에 만든 사례는 Kafka 조회에서 비어 있을 수 있고, Bronze에는 그대로 남아 있습니다. 그럴 때는 `./labs/session01/lab.sh s01-review-run payment`처럼 새 키로 1회차 사례를 다시 만들어 확인합니다. 순서는 [1회차 `demo.sh`](../session01/demo.sh)를 참고합니다.

끝나면 `./scripts/stop.sh`로 데이터를 유지한 채 중지합니다.

## 다음 회차 예고

3회차에는 Kafka 다음 구간을 봅니다. Flink가 Kafka 원문을 Iceberg Bronze에 쓰는 과정(writer·checkpoint·commit)과 지연 측정을 다루고, 회차 말에 각자의 도메인과 원천 테이블 설계를 확정합니다. [개인 프로젝트 설계서](../../docs/project-template.md) 양식을 미리 읽어 두면 좋습니다.

## 참고 문서

- [PostgreSQL 17 — Logical Decoding Concepts](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html): logical decoding, replication slot, WAL 보존
- [PostgreSQL 17 — Publication](https://www.postgresql.org/docs/17/logical-replication-publication.html): publication의 범위와 변경 종류
- [PostgreSQL 17 — ALTER TABLE](https://www.postgresql.org/docs/17/sql-altertable.html): `REPLICA IDENTITY`
- [PostgreSQL 17 — pg_replication_slots](https://www.postgresql.org/docs/17/view-pg-replication-slots.html): `active`, `restart_lsn`, `confirmed_flush_lsn`, `wal_status`
- [PostgreSQL 17 — wal_level](https://www.postgresql.org/docs/17/runtime-config-wal.html#GUC-WAL-LEVEL): `minimal`·`replica`·`logical`의 차이
- [Debezium 3.2 — PostgreSQL connector](https://debezium.io/documentation/reference/3.2/connectors/postgresql.html): snapshot, 이벤트 구조, tombstone, 커넥터 설정
- [Kafka 3.9 — Kafka Connect](https://kafka.apache.org/39/documentation.html#connect): worker·connector·task와 converter

## 데이터 흐름

![데이터 흐름](../../docs/diagrams/01-data-flow.png)

그림 설명과 편집 원본은 [그림 안내](../../docs/diagrams/README.md)에 있습니다.
