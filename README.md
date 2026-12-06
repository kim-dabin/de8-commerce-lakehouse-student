# CDC로 만드는 준실시간 OLAP 레이크하우스

데이터 엔지니어링 실무 스터디(8회)의 공통 예제와 학생용 실습 자료입니다. 운영 DB(OLTP)의 변경을 CDC로 받아 Iceberg에 준실시간으로 쌓고, Spark SQL과 dbt로 분석 마트를 만듭니다. 마지막에는 각자 고른 도메인의 파이프라인을 만들고, 왜 그렇게 설계했는지를 코드·조회 결과·실험 기록으로 설명할 수 있는 것이 목표입니다.

**이번 회차:** [1회차 수업 자료](labs/session01/README.md) · [1회차 워크시트](labs/session01/sql/student-worksheet.sql)

## 무엇을 만드나

```text
PostgreSQL(OLTP) -[Debezium]-> Kafka -[Flink]-> Iceberg Bronze  원천 사실 SSOT
                                                      |
                                              [Spark SQL MERGE]
                                                      v
                                                Iceberg Silver  엔티티 상태 SSOT
                                                      |
                                                [dbt + Spark]
                                                      v
                                                 Iceberg Gold   공식 지표 SSOT
```

세 계층은 모두 Iceberg에 있는 Cold 정본입니다. Silver·Gold 갱신은 Airflow로 30분마다 실행할 수 있습니다(선택).

회차로 보면 1~3회차에 실시간 CDC 수집(PostgreSQL → Bronze)을, 4~7회차에 Cold 레이어(Silver·Gold)를 만들고, 6~8회차에 거버넌스와 운영(OpenMetadata, Airflow, Iceberg 유지보수)을 붙입니다. 결과는 1회차부터 Lakehouse Explorer(조회 전용 웹 화면)에서 Bronze·Silver·Gold를 대조하며 확인하고, Hot 서빙(StarRocks·ClickHouse·MV 등)과 BI·AI 소비는 그 위의 확장입니다.

세 가지 기준으로 설계합니다.

- **준실시간 OLAP과 신선도(Freshness).** 초 단위 스트리밍 서빙이 아니라, 원천 변경이 수십 초~수 분 안에 분석 테이블에 반영되는 구조입니다. "빠르다"가 아니라 "원천 변경이 언제까지 조회 결과에 반영됐는가"로 확인합니다.
- **계층별 SSOT(Single Source of Truth).** 같은 질문에 팀마다 다른 숫자가 나오지 않도록 계층마다 정본의 책임을 나눕니다. Bronze는 **원천 사실 SSOT**(원천 변경 이력 c·u·d), Silver는 **엔티티 상태 SSOT**(키별 현재 상태, 삭제 표시 포함), Gold는 **공식 지표 SSOT**(지표와 그 테스트)입니다. 모델·컬럼·계약·테스트는 dbt 코드가, 오너십·용어 같은 카탈로그 정보는 OpenMetadata가 정본입니다(5~6회차).
- **Hot / Cold 역할 분리.** 이 저장소가 실습하는 범위는 정본과 이력을 보관하는 Cold 계층(Iceberg)입니다. 빠른 응답을 위한 서빙용 Hot 계층(StarRocks·ClickHouse·MV 등)은 확장 범위이며, StarRocks 서빙은 과정 중 실습으로 추가될 수 있습니다.

## 8회 로드맵

- **1회차** — OT·아키텍처와 공통 예제 첫 추적: CDC 선택 기준, 준실시간 OLAP·SSOT, Iceberg 내부 구조, Explorer로 c/u/d 이력 확인
- **2회차** — PostgreSQL → Debezium → Kafka 수집: WAL·publication·replica identity·snapshot, 이벤트의 key·before/after·op·LSN·tombstone
- **3회차** — Flink → Iceberg Bronze: writer·checkpoint·commit, 개인 도메인·테이블 설계 확정
- **4회차** — Spark SQL Silver: 중복 제거, 키별 최신 상태, MERGE (여기부터 내 도메인)
- **5회차** — dbt Gold: 분석 모델과 데이터 테스트
- **6회차** — 수정·삭제·소급 정정과 증분·재처리, dbt 계약과 OpenMetadata 거버넌스
- **7회차** — Iceberg 유지보수와 성능: 작은 파일, 재작성, 파티션, 전후 측정
- **8회차** — Airflow 연동, 장애 복구, 운영 점검

1~3회차는 공통 예제로 원리를 익히고, 3회차 말에 각자의 도메인과 원천 테이블 설계를 확정합니다([개인 프로젝트 설계서](docs/project-template.md)). 프로젝트 발표는 8회차 이후 별도 일정입니다. 회차별 자료는 각 수업 전에 이 저장소에 추가합니다([회차별 실습 안내](labs/README.md)).

## 공통 예제

`orders`·`payments`·`refunds` 세 테이블입니다. 결제 100,000원인 주문에 환불을 **20,000원 생성 → 30,000원 정정 → 삭제**합니다. 이 예제에서 삭제는 **환불 철회**를 뜻합니다. 원천 DB에는 현재 행만 남지만 Bronze에는 c·u·d 이력이 모두 남습니다. 이 차이를 Silver와 Gold가 어떻게 해석하는지가 이후 회차의 출발점입니다.

Gold의 `net_paid`는 **주문일 기준 결제 성공액 − 환불 성공액**이며 회계상 매출이 아닙니다. 공통 예제는 설명과 비교의 기준일 뿐, 개인 프로젝트를 주문·결제 주제로 맞출 필요는 없습니다.

## 수업 진행 방식

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 **Lakehouse Explorer**(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 결과를 보기 전에 먼저 예측하고, 실제 결과와 대조합니다. 수업 중에 Docker를 띄우거나 파일을 제출하지 않습니다.
- 복습은 각자의 Docker 환경에서 공통 예제를 직접 실행합니다. 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.

## 개인 환경에서 실행하기

필요한 것은 Bash, Python 3.9 이상, Docker Engine과 Docker Compose v2입니다. 기준은 Linux ARM64 컨테이너이며, 다른 CPU에서는 이미지 호환성과 실행 성능을 따로 확인해야 합니다. 실행을 확인한 환경은 Linux ARM64 VM(CPU 6개·RAM 13 GiB)입니다. 최소 사양은 아닙니다. 첫 빌드에는 네트워크가 필요합니다.

```bash
git clone https://github.com/kim-dabin/de8-commerce-lakehouse-student.git
cd de8-commerce-lakehouse-student
cp .env.example .env              # 처음 한 번만
./scripts/bootstrap.sh --build    # Kafka 토픽·Debezium 커넥터·Iceberg 테이블·최초 마트 준비
```

1회차에 본 세 사례(생성·정정·철회)를 내 환경에 만들고 Explorer로 확인합니다.

```bash
./labs/session01/demo.sh
./scripts/lab.sh -f compose.yaml -f compose.observers.yaml up -d --build --no-deps explorer
```

브라우저에서 <http://localhost:28090>을 열고 **SQL** 탭에서 `1회차 · …` 예제를 실행합니다. 화면 사용법은 [Explorer 안내](tools/explorer/README.md)에 있습니다.

자주 쓰는 명령입니다.

```bash
./scripts/verify.sh                            # 수정·삭제가 분석 결과에 반영되는지 확인
./scripts/lab.sh ps                            # 컨테이너 상태
./scripts/lab.sh logs --tail 100 taskmanager   # 로그
./scripts/stop.sh                              # 데이터는 유지하고 중지(savepoint)
./scripts/bootstrap.sh --no-build              # 다시 시작
```

- 호스트 포트가 다른 프로그램과 겹치면 `.env`의 `HOST_PORT_*` 값을 바꿉니다.
- 시작·중지·접속 주소와 점검 순서는 [환경 운영 안내](docs/operations.md)에 있습니다.
- `.env.example`의 값은 격리된 실습용 기본값입니다. 실제 비밀번호, 클라우드 키, 회사 데이터는 커밋하지 않습니다.
- `down -v`는 모든 실습 데이터를 지웁니다. 일반 종료에는 쓰지 않습니다.
- S3 호환 저장소는 MinIO의 커뮤니티 포크인 [SILO](https://github.com/pgsty/silo) 이미지(버전 고정)를 씁니다. Compose 서비스 이름은 `minio`, 버킷은 `warehouse`입니다.

## 기본으로 켜 둔 운영 설정

- **Bronze 메타데이터 증가 제한.** Flink Iceberg sink는 새 데이터가 없어도 빈 체크포인트가 일정 횟수 이어지면 빈 commit을 남깁니다. 기본값(10)이면 체크포인트 10초 기준 약 100초마다 snapshot과 metadata.json이 늘어, 오래 켜 둘수록 메타데이터가 쌓입니다. 그래서 Bronze 세 테이블에 아래 속성을 기본으로 넣었습니다.
  - `flink.max-continuous-empty-commits=360`: 데이터가 없을 때 빈 commit은 최대 1시간에 한 번
  - `write.metadata.delete-after-commit.enabled=true`, `write.metadata.previous-versions-max=20`: 이전 metadata.json은 최근 20개만 보관
- **정기 유지보수 스크립트.** `./scripts/maintain.sh`의 기본 동작은 읽기 전용 `status`입니다. `props`(속성 적용), `expire`(snapshot 만료), `orphans`(고아 파일 정리), `all`은 `--apply`를 붙여야 실제로 바꾸고, 붙이지 않으면 계획만 보여 줍니다. 만료·정리는 24시간 이상 지난 것만 대상으로 하고 최근 snapshot 5개는 남깁니다. 결과는 `artifacts/runs/maintenance-*.json`에 남습니다. 원리는 7회차에서 다룹니다.
- **Gold 갱신 주기 30분.** Airflow DAG `lakehouse_refresh`는 30분마다 Silver와 dbt 모델·테스트를 실행합니다. Airflow는 선택 구성이고, DAG는 일시정지 상태로 만들어집니다.

## 내 도메인 연결 예시

[`examples/personal-domain/`](examples/personal-domain/README.md)은 상품(`products`)·가격(`price_offers`) 테이블을 원천부터 dbt까지 연결할 때 고칠 곳을 보여 주는 예시입니다. 4회차부터 내 도메인을 붙일 때 참고하고, 공통 환경과 분리한 복사본에서 적용합니다.

## 디렉터리

| 경로 | 내용 |
|---|---|
| `compose.yaml`, `docker/` | 공통 Docker 실행 환경 |
| `sql/` | 예제 원천 DB |
| `flink/` | Kafka 원문을 Iceberg Bronze에 저장하는 SQL |
| `scripts/` | 기동·중지(`bootstrap.sh`, `stop.sh`), 검증(`verify.sh`), 유지보수(`maintain.sh`), Silver MERGE(`pipeline.py`) |
| `dbt/` | 분석 모델과 데이터 테스트 |
| `airflow/dags/` | 30분 주기 갱신 DAG |
| `tools/explorer/` | Lakehouse Explorer(조회 전용 웹 화면) |
| `labs/` | 회차별 실습 자료 |
| `examples/` | 내 도메인 연결 예시 |
| `docs/` | 아키텍처·개인 설계서·환경 운영 안내 |

## 참고 문서

- [PostgreSQL logical decoding](https://www.postgresql.org/docs/17/logicaldecoding.html)
- [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/3.2/connectors/postgresql.html)
- [Iceberg Flink writes](https://iceberg.apache.org/docs/1.10.0/flink-writes/)
- [Iceberg Flink configuration](https://iceberg.apache.org/docs/1.10.0/flink-configuration/)
- [Iceberg Spark writes](https://iceberg.apache.org/docs/1.10.0/spark-writes/)
- [Iceberg table maintenance](https://iceberg.apache.org/docs/1.10.0/maintenance/)
- [dbt Spark 연결](https://docs.getdbt.com/docs/local/connect-data-platform/spark-setup)
