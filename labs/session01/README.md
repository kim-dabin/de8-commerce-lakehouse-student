# 1회차 — CDC로 구축하는 준실시간 OLAP과 SSOT

**목표: 흐름을 먼저 알고 설계한다.** 아키텍처와 Hot/Cold 역할을 정리하고, 공통 예제의 환불 한 건이 원천·Kafka·Bronze·Silver·Gold에서 어떻게 보이는지 처음으로 추적합니다.

## 수업 형식

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다. 1부 개념 → 휴식 → 2부 Explorer 대조 → 예측·질의 순서로 진행합니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 학생은 결과를 보기 전에 먼저 예측하고, 화면의 실제 결과와 대조합니다.
- 수업 중에는 Docker를 띄우지 않고 파일도 제출하지 않습니다. 관찰 메모는 선택입니다.
- 오늘은 개인 테이블 DDL·DML을 작성하지 않습니다. 개인 도메인·테이블 설계는 3회차 말에 확정합니다.

## 수업 전 준비

1. 저장소를 clone합니다.

   ```bash
   git clone https://github.com/kim-dabin/de8-commerce-lakehouse-student.git
   ```

2. [`sql/student-worksheet.sql`](sql/student-worksheet.sql)을 편집기에 열어 둡니다. 수업 중에는 이 파일 하나만 씁니다. PostgreSQL과 Spark SQL이 섞여 있으므로 파일 전체를 한 번에 실행하지 않습니다.

## 1부 · 개념

### 8회 로드맵

- **1회차:** 큰 그림과 환경 체험. OLTP → 준실시간 OLAP 전환, Hot/Cold와 SSOT, 공통 예제(주문·결제·환불) c/u/d 첫 추적.
- **2\~3회차:** 수집·적재. 2회차는 PostgreSQL → Debezium → Kafka 원천 변경 캡처, 3회차는 Flink → Iceberg Bronze 적재와 지연 측정. 3회차 말에 개인 도메인과 핵심 지표를 확정합니다.
- **4\~6회차:** SSOT 모델링과 거버넌스. 4회차 Spark Silver MERGE와 버전 가드 중복 제거, 5회차 dbt Gold 모델링, 6회차 데이터 계약·리니지·소급 정정.
- **7\~8회차:** 유지보수와 장애 복구. 7회차 Iceberg 유지보수(작은 파일·snapshot·메타데이터), 8회차 장애 복구와 Airflow 연동.

1\~3회차는 공통 예제로 원리를 익히고, 4회차부터 각자의 도메인으로 확장합니다. 프로젝트 발표는 8회차 이후 별도 일정입니다.

### 왜 SSOT인가

같은 날 매출을 물었는데 팀마다 숫자가 다를 수 있습니다. 결제 100,000원에 환불이 20,000원으로 생성됐다가 30,000원으로 정정되고 다시 철회된 주문을 생각해 봅니다.

- 어젯밤 배치 파일을 본 팀은 오늘 오전의 정정·철회를 모릅니다.
- 운영 DB를 환불 생성 직후에 조회한 팀은 20,000원만 반영합니다.
- 각자 만든 SQL로 집계한 팀은 철회 조건을 빠뜨릴 수 있습니다.

사람의 실수라기보다 각자 데이터를 뽑아 쓰는 구조의 문제입니다. SSOT(Single Source of Truth)는 사람·BI 대시보드·AI 중 누가 조회해도 같은 원천과 같은 계산 기준으로 같은 숫자가 나오게 하는 기준입니다.

### OLTP에서 바로 분석하면 무너지는 세 가지

1. **워크로드 충돌.** 운영 DB에 무거운 GROUP BY·다중 조인을 실행하면 CPU와 버퍼 캐시를 거래 처리와 나눠 쓰게 되어 주문·결제 지연이 늘어날 수 있습니다.
2. **이력 소멸.** 운영 DB는 행의 현재 값만 보관합니다. 환불 금액을 덮어쓰거나 행을 물리 삭제하면 이전 값과 변경 시점을 원천 테이블에서 다시 볼 수 없습니다.
3. **이중 쓰기 불일치.** 애플리케이션이 DB와 Kafka·검색엔진에 따로 쓰면 장애나 지연으로 한쪽만 성공하거나 순서가 바뀔 수 있습니다. DB에 커밋된 변경의 기준은 DB의 커밋 로그입니다.

해결 방향은 운영 DB의 트랜잭션 로그(PostgreSQL WAL)를 읽어 분석 전용 공간으로 옮기고, 분석 쿼리를 운영 DB에서 분리하는 것입니다.

### 전체 복사 · 증분 조회 · 로그 기반 CDC

| 방식 | 가져오는 것 | 장점 | 한계와 운영 비용 |
|---|---|---|---|
| 주기적 전체 복사 | 조회 시점의 테이블 전체 | 구현과 검증이 가장 단순 | 테이블이 커지면 DB 읽기 부하 증가, 주기 사이의 중간 변경 유실 |
| `updated_at` 증분 조회 | 마지막 조회 이후 바뀐 행 | 전체 복사보다 부하가 적음 | 물리 DELETE 감지 불가, 두 조회 사이에 덮어쓴 중간 변경 유실 |
| 로그 기반 CDC | 커밋된 행 변경 이벤트(c/u/d와 before/after) | 운영 DB 쿼리 부하가 적고, 물리 삭제와 중간 변경을 이벤트로 받음 | 초기 snapshot 부하, WAL 보존, 재전달 시 중복 처리와 복구 위치 설계가 필요 |

하루 한 번 갱신으로 충분하고 삭제 추적이 필요 없다면 배치가 맞는 선택입니다. 이력 보존과 짧은 지연이 함께 필요할 때 CDC를 고릅니다. CDC가 원천 부하나 운영 비용을 없애 주는 것은 아닙니다.

### 준실시간 OLAP과 신선도

| 구분 | 지연 | 특징 |
|---|---|---|
| 일배치 DW | 수 시간 \~ D+1 | 구현·운영이 단순하지만 당일 환불·장애에 바로 대응하기 어렵습니다. |
| **준실시간 OLAP (이 스터디의 목표)** | 수십 초 \~ 수 분 | CDC → Bronze 적재 → Silver/Gold 변환·검증. 다중 테이블 조인 정합성, 늦게 온 데이터의 소급 정정, SSOT를 함께 다룹니다. |
| 초저지연 스트리밍 | 밀리초 \~ 1초 | 사기 탐지·이상 감지 알림에 맞습니다. 복잡한 조인과 장애 후 재처리가 어렵고 상시 클러스터 비용이 큽니다. |

신선도(Freshness)는 "빠르다"가 아니라 "원천 변경이 언제까지 조회 결과에 반영됐는가"로 확인합니다. Bronze 적재와 Silver·Gold 갱신은 주기가 다르므로 지연도 따로 봅니다.

### Hot / Cold 분리

- **Cold 계층 · Apache Iceberg (이 스터디의 실습 범위).** 변경 이력 보존, 버전 가드 중복 제거, 소급 정정, SSOT 정본을 맡습니다. 오브젝트 스토리지(S3·SILO) 기반의 저비용 저장, Time Travel, 스키마 진화가 강점입니다. 커밋이 잦으면 작은 파일과 메타데이터가 늘어나는 약점이 있어 7회차에서 유지보수를 다룹니다.
- **Hot 계층 · 고속 서빙 OLAP / MV (확장 범위).** 최근 기간의 빠른 조회, 동시 접속이 많은 대시보드, BI·AI 서빙을 맡습니다. StarRocks, ClickHouse, Materialized View 같은 기술이 예입니다. 이 중 StarRocks 서빙은 과정 중 실습으로 추가될 수 있습니다. 도입 전에 실제 조회 패턴·허용 지연·정합성 요구를 먼저 확인합니다.

### Medallion과 계층별 SSOT

| 계층 | SSOT 책임 | 하는 일 |
|---|---|---|
| **Bronze** | 원천 사실 SSOT | Kafka CDC 원문을 가공하지 않고 토픽별 테이블에 append합니다. 원천에서 삭제된 행의 변경 이력도 남습니다. |
| **Silver** | 엔티티 상태 SSOT | PostgreSQL LSN과 Kafka offset으로 중복을 제거하고, 버전 가드 MERGE로 키별 최신 상태(삭제 표시 포함)를 유지합니다. |
| **Gold** | 비즈니스 지표 SSOT | dbt 모델과 테스트로 `net_paid`(순결제액) 같은 비즈니스 지표를 한 곳에서 정의하고 검증합니다. |

세 계층은 모두 Iceberg에 있는 Cold 정본입니다. Bronze·Silver·Gold는 논리적인 테이블 계층이며 서로 다른 저장 서버를 뜻하지 않습니다.

정본을 지키는 거버넌스 역할은 5\~6회차에 나눕니다. 모델·컬럼 명세, 계약, 품질 테스트, 계산 SQL은 dbt 코드(yml·SQL)가 정본이고, 업무 용어·책임자·리니지·소비 채널 같은 카탈로그 정보는 OpenMetadata가 정본입니다.

### Iceberg 3계층 — Catalog → Metadata → Data

오브젝트 스토리지에 Parquet 파일만 쌓아서는 테이블이 되지 않습니다. Iceberg는 세 계층으로 파일 위에 트랜잭션을 올립니다.

1. **Catalog (이 환경은 PostgreSQL JDBC Catalog).** 테이블마다 현재 유효한 `metadata.json` 위치를 보관하고, 커밋할 때 이 포인터를 원자적으로 바꿉니다.
2. **Metadata.** `metadata.json` → manifest list → manifest 순서로 snapshot 목록, 파티션 통계, 현재 snapshot에 속한 데이터 파일 목록을 기록합니다.
3. **Data.** SILO(서비스명 minio)의 `warehouse` 버킷에 있는 불변 Parquet 파일입니다.

이 구조 덕분에 쓰는 동안에도 읽는 쪽은 이전 snapshot을 보고(커밋 시 포인터만 교체), 행 단위 MERGE·DELETE(4회차), 특정 snapshot 시점 조회(Time Travel)가 가능합니다. 대신 메타데이터 파일이 계속 늘어나므로 만료·compaction 같은 유지보수가 필요합니다(7회차).

## 2부 · Explorer 대조

### 실행 환경

기본 Compose 환경은 상시 컨테이너 9개로 구성됩니다. 1\~3회차 범위는 PostgreSQL → Debezium → Kafka → Flink → 토픽별 Iceberg Bronze입니다.

| 서비스 | 역할 |
|---|---|
| `source-db` | 원천 PostgreSQL. `orders`·`payments`·`refunds`의 c/u/d가 WAL에 기록됩니다. |
| `connect` | Debezium. WAL에서 변경을 읽어 JSON 이벤트로 만듭니다. |
| `kafka` | 테이블별 토픽 `cdc.public.*`에 이벤트를 보관합니다. |
| `jobmanager`, `taskmanager` | Flink SQL 작업 `cdc-bronze`가 Kafka 원문을 Bronze에 append합니다. |
| `minio`, `catalog-db` | SILO(서비스명 minio)가 Parquet·메타데이터 파일을, 별도 PostgreSQL이 Iceberg JDBC Catalog를 맡습니다. |
| `spark` | Iceberg 테이블 조회와 Silver·Gold 변환(Spark Thrift, dbt)을 맡습니다. |
| `runner` | 점검·실습 스크립트를 실행하는 보조 컨테이너입니다. |

이 밖에 `airflow`(선택 프로필, 8회차)와 Explorer(조회 전용 관찰 도구, `compose.observers.yaml`)가 따로 있습니다. 공통 Bronze는 토픽마다 테이블 하나(`lake.bronze.orders`·`lake.bronze.payments`·`lake.bronze.refunds`)입니다. Flink checkpoint·savepoint는 Iceberg 데이터와 분리된 전용 볼륨에 저장합니다.

### Flink 적재 코드에서 볼 4곳 — 워크시트 [A]

[`flink/ingest.sql.template`](../../flink/ingest.sql.template)을 읽고 워크시트 [A]의 네 질문에 주석으로 답합니다.

| [A] | 코드 | 볼 점 |
|---|---|---|
| 1 | `'catalog-impl'='...JdbcCatalog'`, `'warehouse'='s3://warehouse/'` | JdbcCatalog는 테이블별 현재 `metadata.json` 위치(포인터)만 보관하고, 메타데이터와 Parquet 파일은 warehouse(SILO)에 저장됩니다. |
| 2 | `'topic-pattern'`, `'format'='raw'` | 세 토픽의 Kafka value를 파싱하지 않고 문자열 그대로 `payload`에 담습니다. 원천 컬럼이 바뀌어도 Bronze 스키마는 그대로입니다. |
| 3 | checkpoint 설정 | checkpoint 완료만으로 끝이 아닙니다. 이어지는 Iceberg 커밋이 Catalog에 기록되어야 SELECT로 보입니다. |
| 4 | `WHERE payload IS NOT NULL` | value가 null인 tombstone을 제외하고, op=d 삭제 이벤트를 포함한 non-null 이벤트를 남깁니다. |

### 환불 한 건 예측 — 워크시트 [B]·[C]

화면을 열기 전에 먼저 예측합니다. 이 예제에서 DELETE는 **환불 철회**를 뜻합니다.

- 준비: 주문 `o1`, 결제 `p1` = 100,000원(성공).
- STEP 1 · op=c: 환불 `r1` 20,000원 생성. 원천 1행.
- STEP 2 · op=u: 같은 환불을 30,000원으로 정정. 새 환불이 아니라 같은 행을 덮어씁니다. 원천 1행.
- STEP 3 · op=d: 환불 철회(물리 DELETE). 원천 0행.

워크시트 [B]에 UPDATE·DELETE 뒤 같은 `refund_id`를 확인하는 SELECT를 쓰고, [C]에 c/u/d 각각의 key·op·before.amount·after.amount를 적습니다. 그리고 STEP 3 뒤에 원천 `refunds`와 Bronze `refunds`에 이 환불 키의 행이 각각 몇 개 있을지 예측합니다.

### 원천은 덮어쓰고, Bronze는 이력을 쌓는다

| 단계 | PostgreSQL 원천 현재 상태 | Kafka 이벤트 (Bronze `payload`) | Iceberg Bronze |
|---|---|---|---|
| INSERT 20,000 | 1행, 20,000 | op=c, before=null, after.amount=20000 | 이 키의 이력 1행 |
| UPDATE 30,000 | 1행, 30,000 (20,000은 원천에서 사라짐) | op=u, before.amount=20000, after.amount=30000 | 이력 2행 |
| DELETE | 0행 | op=d, before.amount=30000, after=null | 이력 3행 (c·u·d) |

UPDATE·DELETE의 before에 이전 금액이 담기는 것은 예제 원천 테이블에 `REPLICA IDENTITY FULL`을 설정했기 때문입니다. PostgreSQL 기본값(`DEFAULT`)에서는 before에 PK 외 컬럼이 비어 있을 수 있습니다(2회차에서 자세히 다룹니다). 환경을 처음 띄울 때 이미 있던 행은 초기 snapshot으로 읽혀 op=r로 들어옵니다.

Flink는 Kafka key를 별도 Bronze 컬럼으로 저장하지 않습니다. 원천 PK는 `payload`에서 찾고, DELETE는 after가 null이므로 `before.refund_id`를 봅니다. 워크시트 [D]의 조회도 before·after 양쪽을 조건에 넣습니다.

### 삭제 뒤 tombstone은 Bronze에 넣지 않는다

DELETE 한 번에 Kafka에는 같은 키로 메시지가 두 건 들어옵니다.

1. **삭제 이벤트:** op=d, before=삭제 전 행, after=null. 삭제 사실과 직전 값을 전달합니다.
2. **tombstone:** key만 있고 value=null. Kafka 로그 컴팩션이 나중에 이 키의 이전 레코드를 정리할 수 있도록 Debezium이 보내는 삭제 표시입니다(`tombstones.on.delete=true`).

Flink의 `WHERE payload IS NOT NULL`이 tombstone을 제외하므로 Bronze에는 c·u·d 세 이력만 남습니다. 그래서 Kafka 메시지 수와 Bronze 행 수를 그대로 비교하지 않습니다.

Bronze의 세 행 금액을 단순 합산하면 20,000 + 30,000 = 50,000원이라는 틀린 환불액이 나옵니다. 이 문제를 4회차 Silver(키별 최신 1행, `is_deleted=true`)와 5회차 Gold(`net_paid` 재계산)가 해결합니다. 오늘 Explorer에서는 미리 적재된 세 사례로 Silver·Gold 결과까지 함께 봅니다.

### "RUNNING"이 아니라 데이터로 도착을 증명한다

Flink 작업이 RUNNING이라는 상태 표시만으로는 데이터가 도착했다고 말할 수 없습니다. 세 구간을 데이터로 확인합니다.

1. **원천 상태:** PostgreSQL에서 SELECT로 현재 행을 확인합니다(생성·정정 뒤 1행, 철회 뒤 0행).
2. **전달 위치:** Kafka의 topic·partition·offset과 op·before/after를 확인합니다.
3. **저장 결과:** 같은 topic·partition·offset이 Bronze에 정확히 1건(copies = 1) 저장됐는지 대조합니다.

```sql
-- 같은 Kafka 위치가 Bronze에 두 번 이상 저장됐는지 확인
SELECT topic, partition_id, kafka_offset, count(*) AS copies
FROM lake.bronze.refunds
GROUP BY topic, partition_id, kafka_offset
HAVING count(*) > 1;
```

| 관찰 | 먼저 확인할 구간 |
|---|---|
| 원천만 바뀜 | 커밋 여부, 수집 대상 테이블, Debezium 커넥터 |
| Kafka에 있고 Bronze에 없음 | 토픽 패턴, Flink checkpoint, Iceberg 커밋·저장소 접근 |
| Bronze는 최신, Silver·Gold는 과거 값 | Silver·Gold 변환을 실행했는지 |

같은 키의 c/u/d가 서로 다른 offset으로 들어온 것은 정상 이력이고, 같은 offset이 여러 번 저장된 것은 중복입니다. offset 순서는 같은 토픽·파티션 안에서만 비교합니다. 이번 세 사례의 대조를 전체 데이터의 무누락·장애 복구 보장으로 넓혀 해석하지 않습니다. 재전달·복구 실험은 후속 회차에서 다룹니다.

## Explorer `1회차 · …` 예제

Explorer의 **SQL** 탭 예제 목록에 아래 9개가 있습니다. 세 사례는 `s01-demo-c`(생성만), `s01-demo-u`(생성 → 정정), `s01-demo-d`(생성 → 정정 → 철회)입니다.

| 예제 | 보는 것 |
|---|---|
| `1회차 · 환불 r1 Bronze 이력 · 생성·정정·철회 세 사례` | 세 사례 환불의 Bronze 이력. offset별 op, before/after 금액, `source.lsn` |
| `1회차 · 환불 r1 Silver 현재 상태 · 세 사례` | 키별 현재 상태 한 행. 금액, 상태, `is_deleted`, 반영한 LSN·offset |
| `1회차 · 주문 o1 Gold 순결제액 · 세 사례` | 주문별 `paid`·`refunded`·`net_paid` |
| `1회차 · 층별 한눈에 · Bronze 이력 수·Silver·Gold` | 사례마다 Bronze 이력 수, Silver 금액·삭제 표시, Gold `net_paid`를 한 줄로 비교 |
| `1회차 · 철회 사례 이력이 들어 있는 Bronze 파일` | 철회 사례의 c/u/d가 저장된 Parquet 파일 경로(`_file`) |
| `1회차 · Bronze refunds 최근 metadata.json 3개` | Catalog가 가리켜 온 `metadata.json` 이력 |
| `1회차 · Bronze refunds 최근 snapshot 5개` | 커밋별 snapshot, 추가된 행·파일 수, manifest list 경로 |
| `1회차 · Bronze refunds manifest 목록` | 현재 snapshot의 manifest와 데이터 파일 수 |
| `1회차 · Bronze refunds 현재 데이터 파일` | 현재 Parquet 파일 경로, 행 수, 크기 |

뒤의 네 예제는 Catalog → Metadata → Data를 따라가는 순서입니다. 결과의 경로를 누르면 **파일** 탭에서 실제 파일 내용을 볼 수 있습니다.

## 수업 후 복습

각자의 Docker 환경에서 오늘 본 세 사례를 직접 만들고 확인합니다. 환경 요건은 [저장소 README](../../README.md#개인-환경에서-실행하기)를 봅니다.

```bash
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build
./labs/session01/demo.sh          # s01-demo-c / -u / -d 세 사례 준비, Silver·Gold 갱신
```

[Explorer 안내](../../tools/explorer/README.md)에 따라 Explorer를 켜고, **SQL** 탭에서 `1회차 · …` 예제를 차례로 실행합니다. 워크시트 [A]\~[C]를 작성하고 예측과 실제 결과가 달랐던 점, 남은 질문을 정리합니다. 과제 형식과 기한은 Discord 공지를 따릅니다.

`demo.sh`는 이미 준비된 사례를 건너뛰고 기존 데이터를 지우지 않습니다. 한 사례의 원천·Kafka 대조를 직접 보고 싶다면 `./labs/session01/lab.sh s01-demo-d kafka`처럼 실행합니다.

## 다음 회차 예고

2회차에는 수집 내부를 봅니다. PostgreSQL WAL과 publication, `REPLICA IDENTITY`에 따른 before 값의 차이, Debezium 이벤트의 key·before/after·op·LSN·tombstone을 다루고 이벤트를 직접 해석합니다.

## 데이터 흐름

![데이터 흐름](../../docs/diagrams/01-data-flow.png)

그림 설명과 편집 원본은 [그림 안내](../../docs/diagrams/README.md)에 있습니다.
