# 회차별 실습 안내

## 수업 형식

- 수업은 120분(본편 100분 + 휴식 5분 + 예측·질의 15분)입니다.
- 강사가 실행하고 화면을 공유하며, 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 결과를 보기 전에 먼저 예측하고 실제 결과와 대조합니다. 수업 중에는 Docker를 띄우거나 파일을 제출하지 않습니다.
- 복습은 각자의 Docker 환경에서 합니다. 실행 방법은 [저장소 README](../README.md#개인-환경에서-실행하기), 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.
- Windows 사용자는 먼저 저장소 README의 [Windows에서 실행하기](../README.md#windows에서-실행하기)를 봅니다.

## 8회 로드맵

- **1회차** — OT·아키텍처와 공통 예제 첫 추적: CDC 선택 기준, 준실시간 OLAP·SSOT, Iceberg 내부 구조, Explorer로 c/u/d 이력 확인
- **2회차** — PostgreSQL → Debezium → Kafka 수집: WAL·publication·replica identity·snapshot, 이벤트의 key·before/after·op·LSN·tombstone
- **3회차** — Flink → Iceberg Bronze: writer·checkpoint·commit, 개인 도메인·테이블 설계 확정
- **4회차** — Spark SQL Silver: 중복 제거, 키별 최신 상태, MERGE (여기부터 내 도메인)
- **5회차** — dbt Gold: 분석 모델과 데이터 테스트
- **6회차** — 수정·삭제·소급 정정과 증분·재처리, dbt 계약과 OpenMetadata 거버넌스
- **7회차** — Iceberg 유지보수와 성능: 작은 파일, 재작성, 파티션, 전후 측정
- **8회차** — Airflow 연동, 장애 복구, 운영 점검

1\~3회차는 공통 예제로 원리를 익히고, 3회차 말에 각자의 도메인과 원천 테이블 설계를 확정합니다. 프로젝트 발표는 8회차 이후 별도 일정입니다.

## 회차 자료

- [1회차 — CDC로 구축하는 준실시간 OLAP과 SSOT](session01/README.md)
- [2회차 — PostgreSQL의 변경이 Kafka 이벤트가 되기까지](session02/README.md)
- [3회차 — Kafka 원문이 Iceberg Bronze에 보이기까지](session03/README.md)
- [4회차 — Bronze 이력에서 Silver 현재 상태로](session04/README.md)
- [5회차 — Silver 상태에서 Gold 지표로: dbt 모델과 데이터 테스트](session05/README.md)
- [6회차 — 이미 보고한 숫자가 바뀔 때: 소급 정정·증분 재처리와 dbt 계약](session06/README.md)

7회차 이후 자료는 각 수업 전에 이 저장소에 추가하고 Discord로 알립니다.
