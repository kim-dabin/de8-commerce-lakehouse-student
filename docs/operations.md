# 개인 실습 환경 운영 방법

## 실행 환경

Linux ARM 컨테이너를 실행할 수 있는 Docker 환경을 사용한다. 저장소를 clone한 뒤 저장소 루트에서 아래 명령을 실행한다. 최초 환경 요건과 실행 순서는 [README](../README.md)를 함께 본다.

수업 중에는 강사 화면(Lakehouse Explorer)을 함께 보고, 수업 후 복습에서는 각자의 환경을 사용한다. 아래 접속 주소는 개인 환경의 localhost 기준이다.

## 시작·중지

```bash
cp .env.example .env
./scripts/bootstrap.sh --build
./scripts/stop.sh
./scripts/bootstrap.sh --no-build
```

`.env` 복사는 최초 구성에서 한 번만 진행하며, 기존 설정 파일이 있으면 덮어쓰지 않는다. 첫 설치·이미지 변경에는 `--build`, 이미지가 준비된 환경을 다시 시작할 때는 `--no-build`를 사용한다. `--no-build`는 이미지 빌드·pull 없이 로컬 이미지만 사용하고, 필요한 이미지가 없으면 중단한다. 옵션을 생략하면 기본으로 빌드한다.

`bootstrap.sh`는 Kafka 토픽, Debezium 커넥터, Iceberg 테이블과 최초 마트를 준비한다. 기존 RUNNING 작업에는 중복 제출하지 않는다. `stop.sh`는 savepoint를 남겨 종료하고 다음 `bootstrap.sh`에서 복원한다. 예고 없이 JobManager까지 사라진 경우에는 재생을 막고 명시적인 복구를 요구한다. 방법은 아래 [stop.sh 없이 꺼졌을 때 복구](#stopsh-없이-꺼졌을-때-복구)에 있다.

환경 준비에 Silver·Gold 작업이 포함되더라도 해당 모델 구현은 4회차 이후 내용이다. 공통 예제 실행 범위는 각 회차 README를 따른다.

**`down -v`는 모든 실습 데이터를 지운다.** 일반 종료에는 사용하지 않는다. 원천·카탈로그·Kafka·SILO(서비스명 minio) 중 일부 볼륨만 초기화하면 서로 맞지 않는 상태가 되므로 독립적인 프로젝트 이름으로 새 환경을 만드는 편이 안전하다.

## stop.sh 없이 꺼졌을 때 복구

`./scripts/stop.sh`를 거치지 않고 Docker나 컴퓨터가 꺼진 뒤 `./scripts/bootstrap.sh`를 실행하면 아래 오류로 멈춘다.

```text
RuntimeError: Previous job has no saved stop point. Recover explicitly; refusing a submission without restored state.
```

JobManager는 실행 중인 job 정보를 메모리에만 두므로 컨테이너가 꺼지면 `cdc-bronze` job도 사라진다. `.runtime/flink-state.json`에는 이전 job id만 있고 `stop.sh`가 남기는 savepoint 경로가 없다. 이 상태에서 새 job을 그냥 제출하면 읽은 위치가 이전 job과 어긋나 Bronze에 중복이나 빠짐이 생길 수 있어서 `scripts/flink_state.py`가 제출을 거부한다. 일부러 둔 안전장치이므로 끄지 않고, 마지막으로 완료된 checkpoint를 직접 골라 복원한다.

아래 명령은 모두 저장소 루트의 같은 터미널에서 순서대로 실행한다. 거부된 `bootstrap.sh`가 컨테이너는 이미 띄웠으므로 그 상태에서 시작한다. 꺼진 뒤 수집 SQL(`flink/ingest.sql.template`)을 바꿨다면 checkpoint와 job 구조가 맞지 않아 복원되지 않으니, 바꾸기 전 내용으로 되돌린 뒤 진행한다.

### 1. 상태 확인

```bash
./scripts/lab.sh ps
curl -fsS http://127.0.0.1:28081/jobs/overview
```

`jobmanager`·`taskmanager`·`runner`가 떠 있고 두 번째 명령이 `{"jobs":[]}`를 출력하면 복구 대상이다. 포트는 `.env`의 `HOST_PORT_FLINK` 값이다. `cdc-bronze`가 RUNNING이면 복구할 것이 없다.

### 2. 마지막으로 완료된 checkpoint 찾기

이전 job id는 `.runtime/flink-state.json`의 `job_id`에 있다. checkpoint는 `flink-state` 볼륨의 `/opt/flink/state/checkpoints/<job id>/chk-N`에 남는다(`compose.yaml`의 `state.checkpoints.dir`, 보존 정책 `RETAIN_ON_CANCELLATION`).

```bash
JOB_ID=$(python3 -c "import json; print(json.load(open('.runtime/flink-state.json'))['job_id'])")
echo "$JOB_ID"
./scripts/lab.sh exec -T jobmanager sh -c "ls -d /opt/flink/state/checkpoints/$JOB_ID/chk-*/_metadata"
```

출력 예시는 `/opt/flink/state/checkpoints/<job id>/chk-42/_metadata`다. `_metadata` 파일이 있는 `chk-N`만 완료된 checkpoint다. 꺼지는 순간 만들던 checkpoint는 번호가 더 커도 `_metadata`가 없으므로 쓰지 않는다. 위 명령은 `_metadata`가 있는 것만 보여 주며, 여러 줄이면 N이 가장 큰 것을 고른다. 다른 job id 폴더의 checkpoint는 쓰지 않는다. `No such file or directory`가 나오면 완료된 checkpoint가 없는 것이므로 [5번](#5-checkpoint가-하나도-없을-때)으로 간다.

고른 폴더(`_metadata`의 상위 폴더)를 변수에 넣는다.

```bash
CHK=/opt/flink/state/checkpoints/$JOB_ID/chk-42   # 42를 위에서 고른 번호로 바꾼다
```

### 3. checkpoint에서 복원해 다시 제출

`bootstrap.sh`는 `.runtime/flink-state.json`에 `savepoint` 경로가 있으면 그 경로에서 상태를 복원해 제출한다(`flink_state.py prepare`가 제출 SQL 앞에 `SET 'execution.savepoint.path'`를 넣는다). 보존된 checkpoint 경로도 같은 설정으로 복원한다. 그래서 고른 경로를 이 파일에 적고 `bootstrap.sh`를 다시 실행한다. 파일은 runner 컨테이너가 만든 것이므로 runner 안에서 고쳐 쓴다.

```bash
./scripts/lab.sh exec -T runner python -c "import json; open('.runtime/flink-state.json','w').write(json.dumps({'job_id':'$JOB_ID','savepoint':'file://$CHK'}))"
cat .runtime/flink-state.json
./scripts/bootstrap.sh --no-build
```

`cat` 출력의 `savepoint`가 `file:///opt/flink/state/checkpoints/<job id>/chk-N` 형태인지 확인한 뒤 `bootstrap.sh`를 실행한다. `RUNNING: <새 job id> (data validation is still required)`가 나오면 제출된 것이다. 실패하면 `artifacts/runs/flink-submit.txt`와 `./scripts/lab.sh logs --tail 100 jobmanager`를 본다. 이전 job id의 checkpoint 폴더는 지우지 않는다.

### 4. 복원 뒤 확인

RUNNING만으로 끝내지 않고 Kafka와 Bronze를 대조한다. 제출 뒤 checkpoint 주기(기본 10초)가 두세 번 지나기를 기다린 다음 실행한다.

```bash
./labs/session03/lab.sh job
```

`checkpoint_counts`의 `restored`가 1이고 `completed`가 늘고 있으면 checkpoint에서 복원해 다시 돌고 있는 것이다.

토픽별 Kafka 끝 offset(다음에 쓰일 offset)을 읽는다.

```bash
./scripts/lab.sh exec -T runner python -c "
from kafka import KafkaConsumer, TopicPartition
c = KafkaConsumer(bootstrap_servers='kafka:9092')
for t in ('orders', 'payments', 'refunds'):
    tp = TopicPartition('cdc.public.' + t, 0)
    print(tp.topic, 'end_offset', c.end_offsets([tp])[tp])
"
```

Bronze의 행 수와 offset 범위를 읽는다. Explorer의 `2회차 · 토픽별 offset 범위와 Bronze 행 수` 예제와 같은 SQL이다.

```bash
./scripts/lab.sh exec -T runner python scripts/pipeline.py --sql 'SELECT topic, count(*) bronze_rows, count(DISTINCT partition_id, kafka_offset) distinct_positions, min(kafka_offset) first_offset, max(kafka_offset) last_offset, max(kafka_offset) - min(kafka_offset) + 1 - count(DISTINCT partition_id, kafka_offset) offsets_not_in_bronze FROM lake.bronze.orders GROUP BY topic UNION ALL SELECT topic, count(*) bronze_rows, count(DISTINCT partition_id, kafka_offset) distinct_positions, min(kafka_offset) first_offset, max(kafka_offset) last_offset, max(kafka_offset) - min(kafka_offset) + 1 - count(DISTINCT partition_id, kafka_offset) offsets_not_in_bronze FROM lake.bronze.payments GROUP BY topic UNION ALL SELECT topic, count(*) bronze_rows, count(DISTINCT partition_id, kafka_offset) distinct_positions, min(kafka_offset) first_offset, max(kafka_offset) last_offset, max(kafka_offset) - min(kafka_offset) + 1 - count(DISTINCT partition_id, kafka_offset) offsets_not_in_bronze FROM lake.bronze.refunds GROUP BY topic ORDER BY topic'
```

토픽마다 삭제 이벤트(op=d) 수를 센다.

```bash
./scripts/lab.sh exec -T runner python scripts/pipeline.py --sql "SELECT topic, count(*) delete_events FROM lake.bronze.orders WHERE get_json_object(payload,'\$.op')='d' GROUP BY topic UNION ALL SELECT topic, count(*) delete_events FROM lake.bronze.payments WHERE get_json_object(payload,'\$.op')='d' GROUP BY topic UNION ALL SELECT topic, count(*) delete_events FROM lake.bronze.refunds WHERE get_json_object(payload,'\$.op')='d' GROUP BY topic"
```

| 확인 | 정상일 때 | 어긋나면 |
|---|---|---|
| 중복 | `bronze_rows` = `distinct_positions` | 같은 Kafka 위치가 두 번 저장됨 |
| 끝까지 읽었는지 | `last_offset` = `end_offset` − 1. 토픽의 마지막 메시지가 tombstone이면 − 2 | 차이가 더 크고 잠시 뒤에도 줄지 않으면 job이 따라오지 못하는 것 |
| 중간 빠짐 | `offsets_not_in_bronze` = `delete_events`. 마지막 이벤트가 op=d이면 1 적음 | 차이만큼 tombstone이 아닌 offset이 Bronze에 없음 |

Bronze는 tombstone(value가 null인 메시지)을 저장하지 않으므로 DELETE 한 번마다 offset 하나가 비는 것은 정상이다. 삭제가 없던 토픽은 삭제 이벤트 쿼리 결과에 나오지 않으며 `delete_events`를 0으로 본다. 어느 offset이 비었는지는 Explorer의 `2회차 · 삭제 이벤트 다음 offset · tombstone 자리` 예제와 `./labs/session02/lab.sh s01-demo-d kafka`로 볼 수 있다. 새 변경이 Gold까지 반영되는지는 `./scripts/verify.sh`로 확인한다.

### 5. checkpoint가 하나도 없을 때

첫 checkpoint가 끝나기 전에 꺼졌거나 `flink-state` 볼륨이 지워졌으면 복원할 지점이 없다. 이때는 이전 job 기록을 지우고 상태 없이 새로 제출한다.

```bash
./scripts/lab.sh exec -T runner rm .runtime/flink-state.json
./scripts/bootstrap.sh --no-build
```

새 job은 consumer group `flink-cdc-bronze`가 Kafka에 남긴 위치부터 읽고, 남긴 위치가 없으면 토픽의 처음부터 읽는다(`flink/ingest.sql.template`의 `scan.startup.mode=group-offsets`, `auto.offset.reset=earliest`). 영향은 상황마다 다르다.

- **이 환경에서 checkpoint가 한 번도 완료되지 않았다.** Bronze에 commit된 행도 없으므로 처음부터 읽어도 중복이 없다.
- **이전에는 `stop.sh`로 멈췄고, 다시 시작한 job이 첫 checkpoint 전에 꺼졌다.** group 위치가 마지막 Bronze commit과 같아서 그 자리부터 이어진다.
- **checkpoint가 완료된 적이 있는데 폴더가 없다.** group 위치 기록과 Bronze commit은 checkpoint 완료 뒤에 따로 일어난다. 둘 사이에 꺼졌다면 그 checkpoint 한 번 분량이 중복되거나 빠질 수 있다.

어느 경우든 [4번](#4-복원-뒤-확인)의 대조를 실행한다. 단, 새로 시작한 job이므로 `restored`는 0이다. 중복은 Bronze에 남지만 Silver가 키별 최신 버전만 고르므로 결과 숫자는 유지된다. 빠짐은 이 job으로 채울 수 없다. 빠짐이 확인되면 실습 환경을 처음부터 다시 만든다.

```bash
./scripts/lab.sh down -v
rm -f .runtime/flink-state.json
./scripts/bootstrap.sh --no-build
```

**이 방법은 원천 DB·Kafka·Iceberg 테이블을 포함한 모든 실습 데이터를 지운다.** 직접 넣은 사례(`demo.sh` 등)는 다시 실행해야 한다.

## S3 호환 저장소

S3 호환 저장소는 MinIO 커뮤니티 포크인 [SILO](https://github.com/pgsty/silo)와 [mc](https://github.com/pgsty/mc) 이미지를 사용하며, `compose.yaml`에서 ARM64·AMD64 멀티 아키텍처 이미지 해시까지 고정한다. 서비스 이름과 내부 S3 주소 `http://minio:9000`, `warehouse` 버킷을 사용한다.

## UI와 SQL 접속

Docker 환경을 실행한 컴퓨터의 브라우저에서 아래 주소를 연다. Compose는 호스트 포트를 `127.0.0.1`에 바인딩하므로 같은 컴퓨터에서 접속한다.

| 주소 | 용도 |
|---|---|
| `http://localhost:28081` | Flink 작업·체크포인트 |
| `http://localhost:28080` | Airflow — orchestration 프로필 실행 시 |
| `http://localhost:29001` | SILO(서비스명 minio) 콘솔 — 로그인 값은 로컬 `.env` |
| `http://localhost:24040` | Spark 작업 |
| `http://localhost:28090` | [Lakehouse Explorer](../tools/explorer/README.md) 선택 실행 시 SQL·Iceberg 파일 조회 |
| `http://localhost:28585` | [OpenMetadata](governance.md) 선택 실행 시 dbt 리니지·데이터 계약 |

원천 DB는 localhost 25432, Spark Thrift는 21000, Connect는 28083이다. 컨테이너끼리는 서비스 이름과 내부 포트로 통신하므로 호스트 접속 포트와 구분한다. 여러 프로젝트를 함께 실행할 때는 포트·리소스·스토리지 충돌 여부를 먼저 확인한다.

```bash
./scripts/lab.sh exec -T source-db psql -U source -d app
./scripts/lab.sh exec -T runner python scripts/pipeline.py --sql \
  'SELECT * FROM lake.gold.mart_daily_settlement'
```

## 후속 회차 — Airflow

```bash
./scripts/lab.sh --profile orchestration up -d airflow
./scripts/lab.sh exec -T airflow airflow dags list-import-errors
./scripts/lab.sh exec -T airflow airflow dags unpause lakehouse_refresh
./scripts/lab.sh exec -T airflow airflow dags trigger lakehouse_refresh
```

최초 생성은 paused 상태다. 초기 검증이 끝난 뒤 unpause하면 30분마다 Silver → dbt build를 실행한다. UI 계정은 `admin`, 초기 비밀번호는 Airflow 컨테이너의 `/opt/airflow/standalone_admin_password.txt`에 생성된다. 공유 저장소에 비밀번호를 복사하지 않는다.

Airflow는 내부 runner API에 고정된 작업만 요청한다. Docker 소켓을 넘기지 않는다. API는 호스트 포트를 열지 않으며 신뢰된 수업용 Compose 네트워크를 전제로 한다. runner가 재시작하면 API 실행 이력이 사라지고 Airflow 작업은 실패할 수 있다. 로그를 확인한 뒤 멱등적으로 다시 실행한다.

## 점검 순서

1. 원천 DB에서 변경이 실제 커밋됐는지 확인한다.
2. Connect `/connectors/source-postgres/status`의 커넥터와 태스크 상태를 확인한다.
3. Kafka 토픽에서 이벤트를 확인한다.
4. Flink 체크포인트와 로그를 확인한다.
5. Bronze SQL에서 원문을 조회한다. RUNNING 또는 checkpoint 성공만으로 적재 완료를 판단하지 않는다.
6. Silver 최신 버전·삭제 표시, Gold 기대값, dbt 테스트 결과를 확인한다.

## Bronze 토픽별 테이블

공통 Bronze는 Kafka 토픽마다 테이블 하나(`lake.bronze.orders`·`lake.bronze.payments`·`lake.bronze.refunds`)다. 출처 확인용 `topic` 열을 보관하며, Flink 작업 `cdc-bronze` 하나가 Kafka를 읽어 세 테이블에 나눠 쓴다.

## 후속 회차 — 복구 실험과 경계

`recovery.sh`는 JobManager를 유지한 채 TaskManager를 중지·시작하는 실습이다. Flink가 보관한 checkpoint와 소스 오프셋으로 재개하는지 검증한다. 계획된 종료는 `stop.sh` → `bootstrap.sh`로 savepoint 복원을 사용한다. 수집 설정을 변경한 뒤에는 `ingest-restart.sh`로 같은 작업을 savepoint에서 재시작한다. 작업의 SQL 구조가 바뀌면 상태 호환성을 별도로 확인해야 한다. 임의로 checkpoint·snapshot·객체 파일을 삭제하지 않는다.

브론즈 전체 재조회와 버전 기반 MERGE 덕분에 같은 입력의 재처리는 결과를 유지하지만, 이는 모든 장애에서 end-to-end exactly-once를 보장한다는 뜻은 아니다. 원천 WAL 보존, Kafka 보관 기간, 카탈로그와 객체 데이터의 일관성이 복구 가능 범위를 제한한다.
