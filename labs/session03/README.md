# 3회차 — Kafka 원문이 Iceberg Bronze에 보이기까지

**목표: 변경 한 건이 Bronze에 "보이는" 시점을 설명하고 구간별로 잰다.** Flink SQL job이 Kafka 원문을 Iceberg Bronze에 append하는 과정(writer → checkpoint → commit → snapshot)을 읽고, 원천 커밋부터 Bronze commit까지의 지연을 구간별로 나눠 잽니다. 회차 말에는 각자의 도메인과 원천 테이블 설계를 확정합니다.

## 수업 형식

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다. 1부 개념 → 휴식 → 2부 Explorer 대조 → 내 도메인 설계 확정 → 예측·질의 순서로 진행합니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 학생은 결과를 보기 전에 먼저 예측하고, 화면의 실제 결과와 대조합니다. 오늘 예측 칸은 워크시트 [B]의 세 곳입니다.
- 수업 중에는 Docker를 띄우지 않고 파일도 제출하지 않습니다. 관찰 메모는 선택입니다.
- 오늘은 강사가 [`demo.sh`](demo.sh)로 새 환불 한 건을 넣고, 그 한 건이 Bronze에 보이기까지를 함께 봅니다. 1회차의 세 사례(`s01-demo-c`·`s01-demo-u`·`s01-demo-d`)는 바꾸지 않고 읽기만 합니다.

## 수업 전 준비

1. 저장소 폴더에서 최신 자료를 받습니다.

   ```bash
   git pull --ff-only
   ```

2. [`sql/student-worksheet.sql`](sql/student-worksheet.sql)을 편집기에 열어 둡니다. 수업 중에는 이 파일 하나만 씁니다. [D]만 Spark SQL이므로 파일 전체를 한 번에 실행하지 않습니다.
3. [개인 프로젝트 설계서](../../docs/project-template.md)를 한 번 읽고, 내 도메인 후보 한두 개를 생각해 옵니다. 회차 말에 이 양식으로 설계를 확정합니다.

## 1부 · 개념

### 오늘 보는 구간

2회차에는 PostgreSQL의 변경이 Kafka 이벤트가 되기까지를 봤습니다. 오늘은 그다음, Kafka → Flink → Iceberg Bronze 구간입니다.

| 단계 | 일어나는 일 | 이 저장소에서 확인할 곳 |
|---|---|---|
| 1. 읽기 | Flink의 Kafka source가 세 토픽의 메시지를 읽습니다. | [`flink/ingest.sql.template`](../../flink/ingest.sql.template)의 `kafka_events` |
| 2. 거르기·나누기 | tombstone을 빼고 토픽별 Bronze 테이블로 나눕니다. | 같은 파일의 `EXECUTE STATEMENT SET` |
| 3. 쓰기 | writer가 행을 SILO(서비스명 `minio`)의 Parquet 파일에 씁니다. | `s3://warehouse/bronze/<테이블>/data/` |
| 4. checkpoint | Flink가 읽은 위치와 쓰던 파일 목록을 복구 지점으로 저장합니다. | [`compose.yaml`](../../compose.yaml)의 Flink 설정, Flink 화면 |
| 5. commit | checkpoint가 끝나면 그동안 쓴 파일을 Iceberg 테이블에 확정합니다. 새 snapshot이 생깁니다. | `lake.bronze.<테이블>.snapshots` |
| 6. 조회 | Spark의 새 SELECT가 현재 snapshot을 읽습니다. 여기서 처음 "보입니다". | Explorer SQL 탭 |

### Flink SQL job 하나가 하는 일

[`flink/ingest.sql.template`](../../flink/ingest.sql.template)은 [`scripts/configure.py`](../../scripts/configure.py)가 비밀번호와 checkpoint 주기를 채워 `.runtime/ingest.sql`로 만들고, `bootstrap.sh`가 Flink SQL Client로 제출합니다. 제출된 SQL은 `cdc-bronze`라는 job 하나가 되어 계속 실행됩니다. JobManager가 job과 checkpoint를 조정하고, TaskManager가 실제로 Kafka를 읽고 파일을 씁니다.

**source — `kafka_events`**

```sql
CREATE TEMPORARY TABLE kafka_events (
 payload STRING,
 topic STRING METADATA FROM 'topic' VIRTUAL,
 partition_id INT METADATA FROM 'partition' VIRTUAL,
 kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
 kafka_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
 'connector'='kafka',
 'topic-pattern'='cdc.public.(orders|payments|refunds)',
 'properties.group.id'='flink-cdc-bronze',
 'scan.startup.mode'='group-offsets',
 'format'='raw'
 ...
);
```

- `'format'='raw'`는 Kafka value를 해석하지 않고 문자열 하나(`payload`)로 받습니다. JSON 파싱은 4회차 Silver가 합니다.
- `METADATA FROM`은 메시지 본문이 아니라 Kafka가 붙인 정보(토픽·파티션·offset·timestamp)를 컬럼으로 꺼냅니다. 2회차에 본 Bronze의 위치 컬럼이 여기서 옵니다.
- `topic-pattern` 하나로 세 토픽을 함께 읽습니다. 새 테이블을 수집하려면 이 패턴도 바꿔야 합니다(내 도메인 연결 때 다시 봅니다).

**sink — 토픽별 Bronze 테이블 세 개**

```sql
EXECUTE STATEMENT SET
BEGIN
INSERT INTO lake.bronze.refunds
SELECT payload, topic, partition_id, kafka_offset, kafka_ts, CURRENT_TIMESTAMP
FROM kafka_events WHERE payload IS NOT NULL AND topic = 'cdc.public.refunds';
-- orders, payments도 같은 모양
END;
```

- `EXECUTE STATEMENT SET`은 INSERT 세 개를 job 하나로 묶습니다. Kafka는 한 번 읽고, `topic` 조건으로 나눠 테이블마다 Iceberg sink 하나에 씁니다.
- `WHERE payload IS NOT NULL`은 value가 null인 tombstone만 뺍니다. 2회차에 본 것처럼 op=d 이벤트는 value가 있으므로 남습니다.
- `CURRENT_TIMESTAMP`는 Flink가 그 행을 처리한 시각이고 Bronze의 `ingested_at`이 됩니다. **commit 시각이 아닙니다.** 이 차이가 오늘의 핵심입니다.
- Bronze는 append만 합니다. 같은 키의 정정도 행을 덮어쓰지 않고 한 행을 더 남깁니다. 키별 현재 상태는 4회차 Silver가 만듭니다.

### writer — 행은 파일에 쓰이지만 아직 테이블이 아니다

Iceberg sink는 writer와 committer 두 단계로 나뉩니다.

1. **writer**는 들어오는 행을 열려 있는 Parquet 파일에 계속 씁니다. 이 환경은 parallelism 1이라 테이블마다 writer가 하나입니다.
2. checkpoint가 시작되면 writer는 열린 파일을 닫고, "이번에 쓴 파일 목록"을 committer에게 넘깁니다.
3. **committer**는 그 목록을 checkpoint 상태에 함께 저장합니다. 아직 테이블에는 넣지 않습니다.
4. job 전체의 checkpoint가 완료되었다는 알림을 받으면, committer가 그 파일들을 Iceberg 테이블에 **commit**합니다.

파일이 SILO에 생겼다는 것과 테이블이 그 파일을 읽는다는 것은 다릅니다. Iceberg 테이블은 "현재 snapshot이 가리키는 파일"만 읽습니다. commit 전의 파일은 아무 snapshot에도 들어 있지 않으므로 SELECT에 나오지 않습니다.

### checkpoint — 복구 지점이자 commit 신호

checkpoint는 "Kafka의 어디까지 읽었고, 그때까지 쓴 파일이 무엇인지"를 한 시점으로 저장하는 일입니다. job이 멈췄다가 다시 시작하면 마지막으로 완료된 checkpoint에서 이어서 읽습니다.

| 설정 | 값 | 뜻 |
|---|---|---|
| `execution.checkpointing.interval` | `10s` (`.env`의 `CHECKPOINT_INTERVAL`, 기본 10s) | checkpoint를 시작하는 간격 |
| `execution.checkpointing.mode` | `EXACTLY_ONCE` | 복구했을 때 같은 입력이 상태에 두 번 반영되지 않게 맞춤 |
| `state.checkpoints.dir` | `file:///opt/flink/state/checkpoints` | checkpoint 저장 위치(`flink-state` 볼륨) |
| `externalized-checkpoint-retention` | `RETAIN_ON_CANCELLATION` | job을 취소해도 마지막 checkpoint를 남김 |
| `restart-strategy` | `fixed-delay`, 5초 간격 최대 10번 | task 실패 시 마지막 checkpoint에서 자동 재시작 |

- 주기 10초는 checkpoint를 **시작하는** 간격입니다. checkpoint가 매번 10초 안에 끝난다거나, 변경이 10초 안에 보인다는 보장이 아닙니다.
- Kafka source는 checkpoint가 완료될 때 읽은 위치를 consumer group `flink-cdc-bronze`에도 기록합니다(`scan.startup.mode=group-offsets`). 이 기록은 처음 시작할 때와 모니터링에 쓰이고, 실행 중 복구는 checkpoint에 저장된 위치를 씁니다.
- `./scripts/stop.sh`는 savepoint(사람이 요청해서 만드는 복구 지점)를 남기고 job을 멈춥니다. 다음 `bootstrap.sh`가 그 savepoint에서 이어서 시작합니다.

### commit과 snapshot — 테이블에 보이는 순간

commit 한 번이 Iceberg에서 일어나는 일은 1회차에 본 메타데이터 구조와 같습니다.

```text
새 데이터 파일(Parquet) → 새 manifest → 새 manifest list → 새 metadata.json
→ JDBC Catalog(catalog-db)의 "현재 metadata 위치"를 새 파일로 바꿈  ← 이 한 번의 교체가 commit
```

- 교체는 원자적입니다. 조회하는 쪽은 commit 전 상태나 commit 후 상태 중 하나만 봅니다. 파일 일부만 보이는 중간 상태는 없습니다.
- commit마다 snapshot이 하나 생깁니다. `lake.bronze.refunds.snapshots`의 `summary`에는 이번 commit이 추가한 행 수(`added-records`)·파일 수(`added-data-files`)와 함께, 이 commit을 일으킨 Flink checkpoint ID(`flink.max-committed-checkpoint-id`)가 남습니다. 오늘 checkpoint와 commit을 잇는 근거가 이 값입니다.
- commit은 테이블마다 따로입니다. 한 트랜잭션의 주문·결제라도 `lake.bronze.orders`와 `lake.bronze.payments`의 snapshot은 별개입니다.
- Spark는 Catalog 캐시를 끈 설정(`cache-enabled=false`)이라 새 SELECT마다 현재 metadata 위치를 다시 읽습니다. 이미 실행한 결과 화면이 저절로 바뀌지는 않으므로 다시 실행해서 확인합니다.

### checkpoint와 commit은 일대일이 아니다

| 그 checkpoint 동안 | refunds 테이블에 생기는 것 |
|---|---|
| 환불 변경이 한 건 이상 들어옴 | snapshot 1개, 데이터 파일 1개(writer 1개 기준). 같은 간격 안의 여러 건은 한 파일에 함께 들어갑니다. |
| 환불 변경이 없음 | 아무것도 생기지 않습니다(빈 checkpoint). |
| 빈 checkpoint가 360번 이어짐 | 빈 snapshot 1개(`flink.max-continuous-empty-commits=360`, 10초 주기면 약 1시간에 한 번) |

- 그래서 snapshot의 `flink.max-committed-checkpoint-id`는 연속하지 않고 건너뜁니다. 건너뛴 만큼이 데이터 없이 지나간 checkpoint입니다.
- 세 사례처럼 변경마다 Bronze에 보일 때까지 기다렸다가 다음 변경을 넣으면, 변경마다 파일과 snapshot이 하나씩 생깁니다. 변경이 드문데 주기가 짧으면 작은 파일이 많이 쌓입니다. 정리는 7회차에서 다룹니다.

### checkpoint 주기와 "보이기까지의 지연"

변경 한 건이 Bronze SELECT에 보이려면 그 행을 쓴 뒤 **다음 checkpoint가 시작되고, 끝나고, commit까지 마쳐야** 합니다.

```text
행이 writer에 도착 ──(다음 checkpoint 시작까지 0~10초)──> checkpoint 시작 ──(checkpoint 소요)──> 완료 ──(commit 소요)──> SELECT에 보임
```

- 행이 checkpoint 직전에 도착하면 금방 보이고, 직후에 도착하면 거의 한 주기를 기다립니다. 그래서 같은 환경에서도 잴 때마다 값이 다릅니다.
- 주기를 줄이면 평균 대기는 줄지만 commit·파일·메타데이터가 그만큼 늘어납니다. 늘리면 반대입니다. 주기는 "얼마나 빨리 보여야 하는가"와 "파일·메타데이터 비용"을 함께 놓고 정합니다.
- checkpoint가 실패하면 그 사이의 행은 다음에 성공한 checkpoint까지 보이지 않습니다. 지연이 유난히 길면 checkpoint 이력부터 봅니다.

### 구간별 지연을 재는 법

Bronze 한 행에는 이미 구간별 시각이 들어 있습니다. 새 장비 없이 이 값들의 차이로 구간을 나눕니다.

| 시각 | 어디에 있나 | 누가 기록했나 |
|---|---|---|
| `source.ts_ms` | `payload` | PostgreSQL 트랜잭션 커밋 시각(Debezium이 WAL에서 읽어 옮김) |
| `ts_ms` | `payload` | Debezium이 이벤트를 처리한 시각 |
| `kafka_ts` | Bronze 컬럼 | Kafka 레코드의 timestamp |
| `ingested_at` | Bronze 컬럼 | Flink가 그 행을 처리한 시각(`CURRENT_TIMESTAMP`) |
| `committed_at` | `<테이블>.snapshots` | 그 행이 든 파일을 테이블에 넣은 commit 시각 |

행과 commit은 데이터 파일로 연결합니다. 행의 `_file`(행이 들어 있는 파일 경로) → `<테이블>.entries`(그 파일을 추가한 snapshot ID) → `<테이블>.snapshots`(그 snapshot의 `committed_at`과 checkpoint ID) 순서입니다.

| 구간 | 계산 | 무엇이 걸리나 |
|---|---|---|
| 원천 → Debezium | `ts_ms − source.ts_ms` | WAL 읽기, 이벤트 변환 |
| Debezium → Kafka | `kafka_ts − ts_ms` | Connect의 Kafka 전송 |
| Kafka → Flink | `ingested_at − kafka_ts` | Flink가 새 메시지를 가져와 처리 |
| Flink → commit | `committed_at − ingested_at` | 다음 checkpoint를 기다리고 commit하는 시간 |
| 원천 → Bronze에 보임 | `committed_at − source.ts_ms` | 위 구간의 합 |

- 모든 컨테이너가 같은 호스트 시계를 쓰므로 이 환경에서는 차이를 바로 비교할 수 있습니다. 서버가 여러 대인 실무 환경에서는 시계 차이도 함께 봐야 합니다.
- Explorer 예제와 `./labs/session03/lab.sh <키> latency`가 같은 계산을 합니다. `demo.sh`는 여기에 더해 "Flink가 행을 쓴 뒤에도 비어 있던 조회"가 몇 번이었는지 셉니다.
- snapshot이 만료되면(7회차 유지보수) 그 snapshot의 `committed_at`도 사라져 빈 값이 됩니다.

### 한 번 잰 값과 지연 목표

한 번 잰 지연은 "이 환경에서, 이 시각에, 이 한 건"의 관찰입니다. 지연 목표(예: "원천 변경 후 1분 안에 Bronze에서 조회된다")는 다음을 분리해서 정합니다.

- **설정이 정하는 부분:** checkpoint 주기 때문에 Flink → commit 구간에 0~10초의 대기가 생깁니다.
- **측정 조건:** 한 건인지 여러 건인지, 부하가 있었는지, checkpoint 실패·재시작이 있었는지, 몇 번 쟀는지.
- **목표의 범위:** Bronze에 보이는 것까지인지, Silver·Gold 갱신(Airflow 30분 주기)까지인지. Gold의 지연은 Bronze 지연과 따로 봅니다.

오늘 값은 목표를 정하기 위한 근거 하나입니다. 같은 조건으로 여러 번 재고 분포를 본 뒤에 목표를 말합니다.

## 2부 · Explorer 대조

조회마다 **예측 → 실행 → 대조** 순서로 진행합니다. 예측은 워크시트 [B]의 세 칸에 적습니다.

### Flink 상태부터 — 워크시트 [C]

강사가 `./labs/session03/lab.sh job`과 `./labs/session03/lab.sh checkpoints`로 `cdc-bronze` job 상태, checkpoint 설정(10초, `EXACTLY_ONCE`), 최근 checkpoint의 ID·시작·완료 시각을 보여 줍니다. Flink 화면(`http://localhost:28081`)의 **Checkpoints** 탭에도 같은 값이 있습니다.

- RUNNING과 COMPLETED는 job이 돌고 복구 지점이 만들어지고 있다는 뜻입니다. 특정 변경이 Bronze에 보인다는 증거는 아닙니다.

### 새 변경 한 건 — 예측 1

먼저 예측합니다. Flink가 환불 한 건을 처리했지만 다음 checkpoint가 아직 끝나지 않았다면, Explorer의 새 SELECT에 그 환불이 보일까요?

1. 강사가 `./labs/session03/demo.sh`를 실행합니다. 새 키(`s03-날짜-시각`)로 주문·결제를 준비한 뒤 환불 20,000원 한 건을 넣고, Bronze에 보일 때까지 1초마다 조회합니다.
2. `wait` 출력의 `empty_polls_after_ingested_at`을 봅니다. Flink가 행을 쓴 시각(`ingested_at`) 이후에도 비어 있던 조회 수입니다. 0보다 크면 행이 파일에 쓰였는데도 commit 전이라 보이지 않았던 것입니다.
3. Explorer에서 `3회차 · 기록 시각과 commit 시각 · commit 전에는 보이지 않음`을 실행합니다. `written_but_not_visible_ms`가 `ingested_at`부터 `committed_at`까지, 쓰였지만 보이지 않던 시간입니다.

checkpoint가 우연히 곧바로 끝나면 비어 있던 조회가 0번일 수 있습니다. 그래도 `ingested_at`이 `committed_at`보다 앞선다는 순서는 같습니다.

### 변경 몇 건에 snapshot과 파일 몇 개 — 예측 2

먼저 예측합니다. 환불 한 건에 `lake.bronze.refunds`의 snapshot과 데이터 파일은 몇 개 늘까요? 같은 간격 안에 세 건이 들어오면요?

1. `3회차 · Bronze refunds 최근 commit · 추가 행·파일·checkpoint ID`로 방금 생긴 snapshot의 `added_records`·`added_data_files`를 봅니다.
2. `3회차 · commit 간격 · 시간과 checkpoint ID 차이`로 commit 사이에 checkpoint가 몇 번 지나갔는지 봅니다. 데이터가 없는 checkpoint는 snapshot을 만들지 않습니다.
3. `3회차 · 세 테이블 commit 수 · 데이터 commit과 빈 commit`으로 세 테이블이 각자 commit하는 것과 빈 commit의 수를 봅니다.
4. `3회차 · 현재 데이터 파일 · 테이블별 파일 수·행 수·크기`로 파일당 평균 행 수를 봅니다. 행 수에 비해 파일이 많은 이유를 checkpoint 주기와 연결합니다.

checkpoint ID가 앞 commit보다 작아졌다면 job이 savepoint 없이 새로 제출된 것입니다. ID는 job마다 다시 셉니다.

### 철회 사례 commit 추적

`3회차 · 철회 사례 commit 추적 · 행 → 파일 → snapshot → checkpoint`는 1회차 `s01-demo-d-r1`의 c·u·d 세 행이 각각 어느 파일에 들어 있고, 그 파일을 어느 snapshot이 추가했으며, 그 commit을 어느 checkpoint가 일으켰는지 잇습니다.

- 1회차 `demo.sh`는 변경마다 Bronze에 보일 때까지 기다렸으므로 세 행은 서로 다른 파일·snapshot에 들어 있습니다.
- `checkpoint_id`의 차이는 세 변경 사이에 지나간 checkpoint 수입니다.

### 구간별 지연 — 예측 3

먼저 예측합니다. `demo.sh`로 한 번 잰 원천 → Bronze 지연을 이 파이프라인의 지연 목표라고 말할 수 있을까요?

1. `3회차 · 세 사례 구간별 지연 · 원천 → Debezium → Kafka → Flink → commit`으로 1회차 세 사례의 구간별 지연을 봅니다.
2. `3회차 · 새 사례 구간별 지연 · demo.sh가 만든 s03- 키`로 오늘 넣은 환불을 봅니다. 수업 중에 `demo.sh`를 두 번 실행했다면 두 값을 비교합니다.
3. 대부분의 시간이 어느 구간에 있는지 봅니다. 이 환경에서는 Flink → commit, 즉 checkpoint를 기다리는 구간이 가장 길 것으로 예상합니다. 직접 확인합니다.

같은 환경에서 잰 값끼리도 다릅니다. 행이 checkpoint 주기의 어느 지점에 도착했는지에 따라 달라지기 때문입니다.

### 어느 구간부터 볼까 — 워크시트 [E]

| 관찰 | 먼저 확인할 것 |
|---|---|
| Kafka에는 있는데 Bronze에 없음 | `./labs/session03/lab.sh job`으로 job이 RUNNING인지, `./labs/session03/lab.sh checkpoints`로 그 뒤 checkpoint가 COMPLETED인지, `./labs/session03/lab.sh commits`로 그 뒤 commit이 있었는지. 새 토픽이면 `topic-pattern`에 들어 있는지 |
| checkpoint는 계속 COMPLETED인데 snapshot이 늘지 않음 | 그동안 새 메시지가 없었는지. 데이터 없는 checkpoint는 commit하지 않습니다. |
| checkpoint가 FAILED로 이어짐 | TaskManager 로그(`./scripts/lab.sh logs --tail 100 taskmanager`)에서 SILO·Catalog 연결 오류를 봅니다. 그동안 쓴 행은 보이지 않습니다. |
| SILO에 파일은 있는데 SELECT에 없음 | 그 파일이 어느 snapshot에도 들어 있지 않은지(`<테이블>.files`에 없는지). commit 전이거나 실패한 쓰기의 파일입니다. |
| 행 수에 비해 데이터 파일이 많음 | 파일당 평균 행 수와 checkpoint 주기. 변경이 드물면 commit마다 작은 파일이 생깁니다. |
| 한 사례의 지연만 유난히 김 | 구간별 지연에서 긴 구간. Flink → commit이 길면 그 시각의 checkpoint 실패·재시작 여부 |

오늘 본 조회는 몇 개 사례에 대한 관찰입니다. 전체 데이터의 무누락이나 지연 보장으로 넓혀 해석하지 않습니다.

## Explorer `3회차 · …` 예제

Explorer의 **SQL** 탭에서 **3회차** 버튼을 누르면 아래 8개가 있습니다. 모두 Bronze 테이블과 그 Iceberg 메타데이터 테이블만 조회합니다.

| 예제 | 보는 것 |
|---|---|
| `3회차 · 기록 시각과 commit 시각 · commit 전에는 보이지 않음` | 사례 행의 `ingested_at`, `committed_at`, 쓰였지만 보이지 않던 시간 |
| `3회차 · Bronze refunds 최근 commit · 추가 행·파일·checkpoint ID` | 최근 snapshot 20개의 commit 시각, 추가 행·파일 수, 누적 행·파일 수, checkpoint ID |
| `3회차 · commit 간격 · 시간과 checkpoint ID 차이` | 연속한 commit 사이의 시간과 그 사이에 지나간 checkpoint 수 |
| `3회차 · 세 테이블 commit 수 · 데이터 commit과 빈 commit` | 테이블별 snapshot 수, 데이터가 있는 commit과 빈 commit의 수, 마지막 commit |
| `3회차 · 현재 데이터 파일 · 테이블별 파일 수·행 수·크기` | 현재 snapshot이 읽는 파일 수, 행 수, 파일당 평균 행 수와 크기 |
| `3회차 · 철회 사례 commit 추적 · 행 → 파일 → snapshot → checkpoint` | `s01-demo-d-r1`의 c·u·d 행이 든 파일, 그 파일을 추가한 snapshot과 checkpoint |
| `3회차 · 세 사례 구간별 지연 · 원천 → Debezium → Kafka → Flink → commit` | 1회차 세 사례 환불 이벤트의 구간별 지연(ms) |
| `3회차 · 새 사례 구간별 지연 · demo.sh가 만든 s03- 키` | `demo.sh`가 만든 최근 환불 10건의 구간별 지연(ms) |

## 내 도메인·원천 테이블 설계 확정

1\~3회차의 공통 예제로 본 흐름을 4회차부터 내 도메인에 적용합니다. 오늘은 구현하지 않고, 테이블과 변경의 의미를 확정합니다. 양식은 [개인 프로젝트 설계서](../../docs/project-template.md)입니다.

1. **도메인과 이용자를 한 문장으로 적습니다.** 누가 어떤 판단에 쓰는지, 지금보다 빨리 알아야 하는 상황이 무엇인지 적습니다(설계서 "내가 확인하려는 변화").
2. **원천 테이블 2\~3개를 정합니다.** 테이블마다 한 행의 의미, PK·FK, 바뀔 수 있는 컬럼, 삭제의 의미(물리 삭제인지, 상태 컬럼 변경인지)를 적습니다. 수정이나 삭제가 실제로 일어나는 테이블을 하나 이상 넣습니다(설계서 "원천 모델").
3. **변경 사례를 신규·수정·삭제 하나씩 적습니다.** 바꾸는 키와 값, 변경 뒤에 기대하는 업무 상태를 적습니다. 공통 예제의 "환불 20,000원 생성 → 30,000원 정정 → 철회"가 같은 형식입니다.
4. **Bronze에 무엇이 남을지 확인합니다.** 토픽 이름은 `cdc.public.<테이블>`, Bronze는 토픽마다 테이블 하나이고 컬럼은 공통과 같습니다. UPDATE·DELETE의 이전 값이 필요한 테이블은 `REPLICA IDENTITY FULL`이 필요합니다(2회차).
5. **허용 지연을 Bronze와 Gold로 나눠 적습니다.** 오늘 잰 값을 근거로 쓰되, 한 번 잰 값이 아니라 checkpoint 주기와 측정 조건을 함께 적습니다.
6. **4회차를 위한 초안을 남깁니다.** Silver에서 현재 상태 한 건을 묶을 키와, 같은 키의 변경 중 최신을 고를 기준(공통 예제는 `source.lsn`, 같으면 `kafka_offset`)을 적습니다. 확신이 없으면 질문으로 남깁니다.

- 개인 프로젝트를 주문·결제 주제로 맞출 필요는 없습니다. 공통 예제는 비교 기준입니다.
- 원천 테이블부터 dbt까지 연결할 때 고칠 곳은 [`examples/personal-domain/`](../../examples/personal-domain/README.md)(상품 `products`·가격 `price_offers`)에 예시가 있습니다. 오늘은 읽기만 합니다.
- 설계서는 공통 파일을 직접 고치지 말고 개인 브랜치나 복사본에 작성합니다. 다음 `git pull`에서 충돌하지 않게 하기 위해서입니다.
- 파일 제출은 없습니다. 설계 공유 형식과 기한은 Discord 공지를 따릅니다.

## 수업 후 복습

각자의 Docker 환경에서 오늘 본 commit과 지연을 직접 확인합니다. 환경 요건은 [저장소 README](../../README.md#개인-환경에서-실행하기)를 봅니다.

```bash
git pull --ff-only
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build    # 이미 준비한 환경은 --no-build
./labs/session01/demo.sh          # 1회차 세 사례가 없을 때만 새로 만듭니다
```

1. [Explorer 안내](../../tools/explorer/README.md)에 따라 Explorer를 켭니다. 워크시트 [B]의 세 예측을 먼저 적습니다.
2. Flink job과 checkpoint, Bronze commit 이력을 조회합니다.

   ```bash
   ./labs/session03/lab.sh job                 # job 상태, checkpoint 설정·횟수, Iceberg sink
   ./labs/session03/lab.sh checkpoints         # 최근 checkpoint ID·시작·완료 시각
   ./labs/session03/lab.sh commits refunds     # 최근 snapshot과 commit을 만든 checkpoint ID
   ```

3. 1회차 철회 사례의 구간별 지연을 봅니다.

   ```bash
   ./labs/session03/lab.sh s01-demo-d latency
   ```

4. 새 환불 한 건을 넣고 Bronze에 보이기까지를 따라갑니다. 실행마다 새 키를 쓰므로 여러 번 실행해도 됩니다.

   ```bash
   ./labs/session03/demo.sh                    # 키를 직접 정하려면 ./labs/session03/demo.sh s03-my-run-1
   ```

   출력의 `empty_polls_after_ingested_at`으로 예측 1을, 이어서 `./labs/session03/lab.sh commits refunds`의 맨 위 snapshot으로 예측 2를 확인합니다.

5. `demo.sh`를 서너 번 더 실행하고, Explorer `3회차 · 새 사례 구간별 지연 · demo.sh가 만든 s03- 키`에서 `source_to_commit_ms`가 얼마나 흩어지는지 봅니다. 예측 3의 답을 이 분포로 설명합니다.
6. Explorer에서 `3회차 · …` 예제를 차례로 실행하고, 워크시트 [D]의 관찰 포인트와 대조합니다.
7. 내 도메인 설계서를 정리합니다. 복습 과제와 설계 공유의 형식·기한은 Discord 공지를 따릅니다.

`./labs/session03/lab.sh`는 조회만 합니다. Flink는 REST로 읽기만 하고(job 제출·취소·savepoint 없음), Bronze는 SELECT만 합니다. 데이터를 넣는 것은 `demo.sh`뿐이며, 새 `s03-` 키의 주문·결제·환불 한 건씩만 넣고 다른 행은 바꾸지 않습니다. 주문 시각은 실행 시각이라 1회차 사례와 같은 날짜의 Gold 집계에 섞이지 않습니다.

끝나면 `./scripts/stop.sh`로 데이터를 유지한 채 중지합니다.

## 다음 회차 예고

4회차부터 내 도메인으로 들어갑니다. Bronze에 쌓인 c·u·d 원문에서 같은 키의 변경 중 최신 버전을 고르고(LSN·offset), 중복 전달을 걸러, 키별 현재 상태를 Spark SQL `MERGE`로 Silver에 반영합니다. 공통 예제의 Silver 갱신 코드는 [`scripts/pipeline.py`](../../scripts/pipeline.py)의 `refresh()`입니다. 오늘 확정한 원천 테이블과 키를 가지고 옵니다.

## 참고 문서

- [Flink 1.20 — Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/): checkpoint 주기·모드·보존
- [Flink 1.20 — Monitoring Checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/checkpoint_monitoring/): Checkpoints 탭의 이력·소요 시간·실패
- [Flink 1.20 — Kafka SQL Connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/): metadata 컬럼, `scan.startup.mode`, offset commit
- [Flink 1.20 — Raw Format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/): value 원문 한 컬럼과 null 처리
- [Flink 1.20 — Savepoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/): 계획된 중지와 재개
- [Iceberg 1.10 — Flink Writes](https://iceberg.apache.org/docs/1.10.0/flink-writes/): writer·committer, checkpoint 때 commit, 쓰기 옵션
- [Iceberg 1.10 — Flink Configuration](https://iceberg.apache.org/docs/1.10.0/flink-configuration/): `flink.max-continuous-empty-commits` 등 테이블 속성
- [Iceberg 1.10 — Spark Queries: Inspecting tables](https://iceberg.apache.org/docs/1.10.0/spark-queries/#inspecting-tables): `snapshots`·`files`·`entries`·`metadata_log_entries`, `_file`
- [Iceberg 1.10 — Reliability](https://iceberg.apache.org/docs/1.10.0/reliability/): snapshot과 원자적 commit
- [Iceberg — JDBC Catalog](https://iceberg.apache.org/docs/1.10.0/jdbc/): 현재 metadata 위치를 바꾸는 방식

## 데이터 흐름

![데이터 흐름](../../docs/diagrams/01-data-flow.png)

그림 설명과 편집 원본은 [그림 안내](../../docs/diagrams/README.md)에 있습니다.
