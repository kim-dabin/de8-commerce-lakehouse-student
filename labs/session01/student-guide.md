# 1회차 실습 가이드 — 공통 예제의 변경을 예측하고 수집 결과 확인하기

**120분(본편 100분 + 휴식 5분 + 예측·질의 15분) · 강사 화면 시연(Lakehouse Explorer) + 학생 SQL 작성·결과 대조**

주문·결제를 준비한 뒤 같은 환불 한 건을 입력하고, 금액을 정정하고, 삭제합니다. PostgreSQL의 현재 행과 Kafka 이벤트, Iceberg Bronze의 변경 이력이 어떻게 달라지는지 대조합니다.

Kafka·Spark·Docker·GitHub·S3·Airflow·Kubernetes 정규 과정을 수강한 학생 대상입니다. 이번 회차에는 공통 예제로 전체 흐름을 익힙니다. 개인 프로젝트의 도메인·테이블 설계 확정은 3회차에 진행합니다.

## 수업 전에 준비할 파일

1. [학생 SQL](sql/student-worksheet.sql)을 자신의 작업 폴더에 복사합니다.
2. SQL 편집기와 강사 공유 화면을 함께 볼 수 있게 준비합니다. 수업 중에는 이 SQL 파일 하나만 사용합니다.

수업 중에는 강사가 실행하고 화면을 공유합니다. 학생은 코드를 읽고 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 결과를 확인합니다. 이 시간에 학생이 Docker를 기동하거나 강사 서버에 접속하지는 않습니다. 수업 후 복습에서는 각자 개인 환경을 구성하고 공통 환불 예제를 실행합니다. 학생 SQL의 `my-r1`은 예측용 이름입니다. 강사 시연의 CASE_ID와 개인 실행의 CASE_ID를 구분해서 봅니다.

## 120분 흐름

본편 100분은 1부 개념과 2부 Explorer 대조로 구성하며, 두 부 사이에 5분 쉬고 마지막에 예측·질의 15분을 진행합니다.

| 구분 | 진행 | 학생이 할 일 |
|---|---|---|
| 1부 · 개념 | 8회 로드맵, SSOT·OLTP 분석 문제, 수집 방식 선택 | 1~3회차 공통 예제 → 3회차 말 개인 설계 → 4회차부터 내 도메인으로 이어지는 흐름 이해 |
| 1부 · 개념 | 준실시간 OLAP·신선도, Hot/Cold, Bronze·Silver·Gold, Iceberg 내부 구조 | 각 계층과 Catalog → Metadata → Data의 책임 구분 |
| 휴식 · 5분 | 쉬는 시간 | 2부 준비 |
| 2부 · Explorer 대조 | 실행 환경, ingest.sql 네 곳, 같은 환불의 c/u/d | SQL [A] 코드 읽기·[B] SELECT 작성·[C] 이벤트 예측과 결과 대조 |
| 2부 · Explorer 대조 | 원천·Bronze, tombstone, 도착 증명·지연, 정리 | before/after·offset·copies와 DELETE 지연 한 세트 확인, 개인 환경 복습 안내 확인 |
| 예측·질의 · 15분 | 예측과 실제 결과 재검토·질문 | 달랐던 점과 남은 질문 나누기 |

## 1부 · 개념

1~3회차에는 공통 예제로 수집·적재를 익히고, 3회차 말 개인 설계를 확정합니다. 4회차부터는 내 도메인의 현재 상태와 분석 마트를 구현합니다.

같은 날 매출을 물어도 팀마다 숫자가 달라지는 이유와, 분석 데이터를 하나의 기준(SSOT, Single Source of Truth)으로 모으고 계층마다 책임을 나누는 이유를 살펴봅니다([CDC를 배우는 이유](why-cdc-and-projects.md)). OLTP에서 큰 분석 쿼리를 바로 실행하면 거래 처리와 읽기 자원을 경쟁하고, 여러 조회의 기준 시점도 달라질 수 있습니다. 전체 복사·증분 조회·로그 기반 CDC 중 데이터 규모, 허용 지연, 삭제·중간 변경 보존 요구와 운영 비용에 맞는 방식을 고릅니다.

준실시간 OLAP은 분석용 데이터를 짧은 지연으로 갱신하는 흐름입니다. 신선도(Freshness)는 원천 변경이 어느 시점까지 조회 결과에 반영됐는지로 확인합니다. 정본과 변경 이력을 보관하는 Cold 계층(이 스터디의 Iceberg 실습 범위)과 빠른 응답을 위한 서빙용 Hot 계층(확장 범위)의 역할을 나누고, 각 경로의 지연·저장 비용을 따로 판단합니다.

### 오늘 확인할 경로

[아키텍처 세 장](architecture.md)을 보며 다음을 구분합니다.

- **수집:** PostgreSQL → Debezium → Kafka → Flink → Iceberg Bronze.
- **저장·메타데이터:** MinIO는 데이터와 Iceberg 메타데이터 파일을 저장하고, JDBC Catalog는 현재 테이블 메타데이터의 위치를 관리합니다. Flink checkpoint·savepoint는 별도 상태 볼륨에 저장됩니다.
- **실행:** 실행은 강사가 맡습니다. 학생은 Explorer 화면에서 SQL로 조회한 결과를 자신의 예측과 대조합니다.
- **후속 변환:** Spark SQL Silver와 dbt Gold는 별도 작업이 실행될 때 갱신됩니다. 수업 전 준비 작업과 달리 오늘 c/u/d 시연에서는 refresh를 실행하지 않습니다. Airflow도 정지합니다.

Bronze는 원문 변경 이력, Silver는 키별 현재 상태·삭제 표시, Gold는 활용 지표와 테스트를 책임집니다. 이 처리 계층은 Iceberg 내부 구조인 Catalog → Metadata → Data와 구분합니다. Catalog는 현재 메타데이터 위치를 가리키고, 메타데이터 JSON → manifest list → manifest를 따라 실제 데이터 파일을 찾습니다.

## 휴식 · 5분

개념을 정리하고 2부 Explorer 대조를 준비합니다.

## 2부 · Explorer 대조

### 코드를 읽고 결과 예측하기

강사의 컨테이너·preflight 점검을 함께 보고, 학생은 SQL 파일을 작성합니다. 핵심 상시 서비스는 9개이며 Spark와 runner는 별개입니다. 결과 확인은 Explorer 화면에서 SQL로 합니다. 개인 환경에서 Explorer를 켜는 방법은 [Explorer 안내](../../tools/explorer/README.md)를 따릅니다.

### ingest.sql에서 확인할 네 곳

SQL [A]의 질문을 보며 각 설정의 역할을 주석으로 짧게 정리합니다.

1. `JdbcCatalog`·warehouse 설정: 테이블 메타데이터 위치와 실제 파일 저장소는 어디인가?
2. `topic-pattern`·`format='raw'`: 어떤 토픽의 무엇을 payload로 저장하는가?
3. checkpoint 설정: 데이터가 외부 조회에 보이려면 무엇이 추가로 성공해야 하는가?
4. `WHERE payload IS NOT NULL`: 어떤 메시지를 제외하고 무엇을 보관하는가?

### 같은 환불 한 건의 c/u/d 예측

orders·payments는 준비 데이터입니다. `refund_id`는 환불 PK이고 `payment_id`는 결제를 가리키는 FK입니다.

1. SQL [B]의 UPDATE·DELETE 뒤에 같은 `my-r1`을 조회하는 SELECT를 작성합니다.
2. SQL [C]에 c/u/d의 key·op·before/after를 먼저 예측합니다.
3. UPDATE가 새 환불 추가가 아니라 같은 환불의 금액 정정임을 확인합니다.

| 변경 | 기대 원천 조회 | CDC 기대값 |
|---|---|---|
| INSERT | 같은 PK 한 행, 20000 | c / before=null / after.amount=20000 |
| UPDATE | 같은 PK 한 행, 30000 | u / before.amount=20000 / after.amount=30000 |
| DELETE | 해당 PK 0행 | d / before.amount=30000 / after=null |

예제 원천 테이블에는 `REPLICA IDENTITY FULL`을 설정해 이전 amount를 관찰합니다. 모든 PostgreSQL 기본 설정에서 같은 before 값이 나온다는 뜻은 아닙니다. 기존 행의 초기 스냅샷은 `op=r`이고, 오늘 새로 만드는 환불은 c/u/d로 추적합니다.

### 수집 결과 대조하기

강사는 같은 환불을 **20,000원 입력 → 30,000원 정정 → 삭제**하고, 각 단계의 결과를 Explorer 화면에서 SQL로 확인합니다. 원천 변경 직후에는 아직 수집 결과가 없을 수 있으므로 도착을 기다린 뒤 원천·Kafka 이벤트·Bronze를 대조합니다. 원천은 현재 값을 덮어쓰지만 Bronze에는 c·u·d 이력이 남습니다.

자신의 SQL [C] 예측과 Explorer 화면에서 SQL로 확인한 실제 before/after·Kafka offset·bronze_copies를 대조합니다. 원천 행 수와 op·PK·수집 위치는 강사와 함께 확인합니다. 필요한 내용만 선택해서 메모하고, 전체 JSON을 받아쓸 필요는 없습니다. 상세 대조 자료 요약의 `None`은 JSON의 `null`에 해당합니다.

| 확인할 것 | 판단 근거 |
|---|---|
| 같은 행을 추적하는가 | 원천 PK와 Kafka key의 refund_id 일치 |
| 변경 내용이 맞는가 | 기대 op·before/after와 Kafka·Bronze 내용 대조 |
| 같은 전달 위치가 저장됐는가 | topic·partition·offset 일치, 해당 위치의 bronze_copies=1 |
| 삭제 이력이 남는가 | 원천 0행, 이번 환불 키의 Bronze c/u/d 3건 |

Flink는 Kafka **value 원문과 수집 위치**를 Bronze에 저장합니다. Kafka key는 별도 Bronze 컬럼으로 저장하지 않으며 PK는 payload에서 찾습니다. DELETE는 after=null이므로 before.refund_id를 확인합니다. SQL [D]의 조회 예제도 before·after 양쪽을 조건에 포함합니다.

삭제 이벤트 뒤 Kafka에 남는 value=null tombstone은 Flink 입력에서 제외하고, non-null c/u/d와 초기 스냅샷 r 이벤트는 보관합니다. tombstone을 포함한 Kafka 메시지 수를 Bronze 행 수와 그대로 비교하지 않습니다. **PK가 같아도 c/u/d는 서로 다른 정상 이력**입니다. 같은 Kafka 위치가 반복 저장됐는지와 다른 offset으로 재전달됐는지는 구분합니다. offset 순서는 같은 토픽·파티션 안에서 비교하고 source.lsn을 전역 고유 이벤트 ID로 사용하지 않습니다.

### DELETE 결과에서 지연 한 세트 확인

Explorer 조회 결과와 상세 대조 자료 요약에서 아래 세 값의 의미와 기준 시점을 함께 확인합니다.

| 값 | 뜻 |
|---|---|
| kafka_ts | Kafka 레코드의 timestamp metadata |
| ingested_at | Flink에서 CURRENT_TIMESTAMP를 평가한 처리 시각 |
| wait_observed_seconds | wait 명령 시작 후 Bronze에서 처음 관찰할 때까지의 시간 |

`wait --evidence` 기록이 상세 대조 자료의 wait_observation에 연결되고 요약에는 관찰 시간이 표시됩니다. 관찰 기록이 없으면 값이 없는 이유를 확인하고 추정하지 않습니다.

**RUNNING 상태만으로 도착을 증명하지 않습니다.** 같은 키와 수집 위치의 데이터가 실제로 조회되는지 확인합니다. checkpoint 완료 후 Iceberg commit을 시도하며, **commit 성공과 실제 조회**까지 확인해야 합니다. checkpoint 성공만으로 commit 성공을 보장하지 않고 DML과 스냅샷이 항상 1:1인 것도 아닙니다. 위 세 값만으로 원천 commit부터 분석 마트 반영까지의 전체 지연을 계산할 수는 없습니다.

| 관찰 | 먼저 확인할 구간 |
|---|---|
| 원천만 바뀜 | commit, 수집 대상, connector |
| Kafka에 있고 Bronze에 없음 | 토픽 패턴, Flink 처리·checkpoint, sink commit·저장소 접근 |
| Bronze는 최신, Silver·Gold는 과거 값 | 별도 변환·갱신 실행 여부 |

이번 새 키의 c/u/d 대조를 전체 데이터의 무누락·중복 방지·장애 복구 보장으로 확대하지 않습니다. 재전달·복구 실험은 후속 회차에서 진행합니다.

### 정리와 개인 환경 복습 안내

SQL [A]에서 읽은 설정, [B]의 두 SELECT, [C]의 이벤트 예측을 다시 봅니다. 예측과 실제 결과에서 달랐던 점을 함께 짚고 질문을 나눕니다. SQL [D]는 제공된 조회를 읽고 DELETE 조건을 이해하는 참고용입니다.

수업 중에는 파일을 제출하지 않습니다. 수업 중 메모는 선택입니다. 수업 후에는 개인 환경에서 같은 환불의 20,000원 입력 → 30,000원 정정 → 삭제 예제를 실행하고 예측과 실제 결과의 차이, 남은 질문을 정리합니다. 수업 후 복습 과제의 형식과 기한은 Discord 공지를 따릅니다. 개인 실행과 강사 시연을 구분하고, 확인하지 못한 값은 추정하지 않습니다.

### 개인 환경에서 복습하기

개인 환경 구성은 [README의 환경 요건과 기동 안내](../../README.md), Explorer 기동·접속은 [Explorer 안내](../../tools/explorer/README.md)를 따릅니다. 학생 SQL에는 PostgreSQL·Spark SQL 예제가 함께 있으므로 파일 전체를 한 번에 실행하지 않습니다. 개인 실행에서 직접 확인한 결과를 정리하고, 막히면 오류 화면·진행 지점·질문을 남깁니다. Bronze 실제 Parquet 파일 내용은 다음 수업에서 더 자세히 확인합니다.

2회차에는 공통 예제의 PostgreSQL → Debezium → Kafka 수집을 더 자세히 다룹니다. 오늘은 개인 DDL·개인 DML·지표 설계를 하지 않습니다. 개인 도메인·테이블 설계 확정은 3회차에 진행하며, 관심 도메인은 선택 메모만 남겨도 됩니다. 프로젝트 발표는 8회 스터디 뒤 별도 일정입니다.

## 예측·질의 · 15분

같은 환불의 입력·정정·삭제 뒤 원천과 Bronze가 각각 어떻게 보이는지 다시 예측합니다. SQL [A]의 네 설정과 실제 도착 증거를 연결하고, 예측과 결과가 달랐던 이유와 남은 질문을 나눕니다.
