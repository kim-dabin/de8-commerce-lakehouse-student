# CDC로 만드는 준실시간 OLAP 레이크하우스

데이터 엔지니어링 실무 스터디(8회)의 공통 예제와 학생용 실습 자료입니다. 운영 DB(OLTP)의 변경을 CDC로 받아 Iceberg에 준실시간으로 쌓고, Spark SQL과 dbt로 분석 마트를 만듭니다.

부트캠프 정규 과정(Kafka·Spark·Docker·GitHub·S3·Airflow·Kubernetes)을 마친 분을 위한 스터디입니다. 도구 사용법을 다시 배우기보다, 이미 배운 도구로 자기 도메인의 파이프라인을 설계하고 "왜 이렇게 만들었는지"를 코드·조회 결과·실험 기록으로 설명할 수 있게 되는 것이 목표입니다.

**이번 회차:** [6회차 수업 자료](labs/session06/README.md) · [6회차 워크시트](labs/session06/sql/student-worksheet.sql) · [5회차 수업 자료](labs/session05/README.md)

## 전체 아키텍처

![CDC 기반 준실시간 OLAP & SSOT 아키텍처](docs/diagrams/00-architecture.png)

1. **실시간 CDC 수집 (1\~3회차).** PostgreSQL(OLTP)에 커밋된 변경을 Debezium이 WAL에서 읽어 테이블별 Kafka 토픽에 보냅니다. Flink SQL은 Kafka 원문(raw)과 전달 위치(topic·partition·offset)를 Iceberg Bronze에 append합니다. 수집이 빠짐없이 됐는지는 상태 표시가 아니라 원천 행·Kafka offset·Bronze 저장 결과를 대조해 확인합니다.
2. **Cold 레이어 · 레이크하우스 SSOT 정본 (4\~7회차).** Spark SQL이 LSN·offset 기준으로 중복을 거르고 키별 현재 상태를 Silver에 MERGE합니다. dbt + Spark는 지표 SQL·계약·테스트로 Gold를 만듭니다. 세 계층 모두 Apache Iceberg 테이블이며, 실제 파일은 SILO(서비스명 `minio`)에 저장됩니다.
3. **거버넌스 & 운영 (6\~8회차).** OpenMetadata로 리니지·용어집·오너를, Airflow로 갱신 주기를, Iceberg 유지보수(compaction·snapshot 만료)로 작은 파일과 메타데이터를 관리합니다.
4. **조회 & Hot 서빙 확장.** 1회차부터 Lakehouse Explorer(조회 전용 웹 화면)에서 Bronze·Silver·Gold를 SQL로 대조합니다. StarRocks·ClickHouse·MV 같은 Hot 서빙과 BI·AI 소비는 그 위의 확장이며, StarRocks 서빙은 과정 중 실습으로 추가될 수 있습니다.

### 설계 기준

- **준실시간 OLAP과 신선도(Freshness).** 초 단위 스트리밍 서빙이 아니라, 원천 변경이 수십 초\~수 분 안에 분석 테이블에 반영되는 구조입니다. "빠르다"가 아니라 "원천 변경이 언제까지 조회 결과에 반영됐는가"로 확인합니다. Bronze 도착과 Silver·Gold 반영은 주기가 달라서 지연도 따로 봅니다.
- **계층별 SSOT(Single Source of Truth).** 같은 질문에 팀마다 다른 숫자가 나오지 않도록 계층마다 정본의 책임을 나눕니다. Bronze는 **원천 사실 SSOT**(원천 변경 이력 c·u·d), Silver는 **엔티티 상태 SSOT**(키별 현재 상태, 삭제 표시 포함), Gold는 **비즈니스 지표 SSOT**(지표와 그 테스트)입니다. 모델·컬럼·계약·테스트는 dbt 코드가, 오너십·용어 같은 카탈로그 정보는 OpenMetadata가 정본입니다(5\~6회차).
- **Hot / Cold 역할 분리.** 이 저장소가 실습하는 범위는 정본과 이력을 보관하는 Cold 계층(Iceberg)입니다. 빠른 응답을 위한 서빙용 Hot 계층(StarRocks·ClickHouse·MV 등)은 확장 범위입니다.

## 프로젝트 설계 — 각자 무엇을 만드나

1\~3회차에는 공통 예제(`orders`·`payments`·`refunds`)로 원리를 익히고, 3회차 말에 각자의 도메인을 확정합니다. 원천 테이블 2\~3개와 그 관계(PK/FK), 수정·삭제가 일어나는 사례, 결과를 어디에 쓸지를 정합니다. 4회차부터는 같은 아키텍처를 내 도메인에 적용해 Silver·Gold를 만들고, 수정·삭제·재처리와 운영까지 이어 갑니다. 공통 예제는 비교 기준이며 개인 프로젝트를 주문·결제 주제로 맞출 필요는 없습니다.

설계할 때 아래 질문에 답할 수 있어야 합니다.

1. 누가 어떤 판단에 쓰는 데이터인가?
2. 원천 변경이 얼마나 빨리 반영돼야 하는가?
3. 수정·삭제·중복 전달을 어떻게 처리하는가?
4. 실패하면 어디서부터 다시 처리하는가?
5. 결과가 맞다는 것을 무엇으로 확인하는가?
6. 왜 이 구조를 골랐고, 어떤 비용과 제약을 감수했는가?

최종 결과물은 자기 도메인의 파이프라인 코드와, 그 설계 이유·동작을 보여 주는 조회 결과·실험 기록, 그리고 다른 사람이 실행할 수 있는 문서입니다. "컨테이너가 떠 있다", "Flink가 RUNNING이다", "SQL이 성공했다"만으로 완료로 보지 않고, 실제 데이터와 기대 결과를 대조합니다. 프로젝트 발표는 8회차 이후 별도 일정입니다.

- 설계서 양식: [개인 프로젝트 설계서](docs/project-template.md)
- 내 테이블을 원천부터 dbt까지 연결하는 예시: [`examples/personal-domain/`](examples/personal-domain/README.md)(상품 `products`·가격 `price_offers`)

## 8회 로드맵

- **1회차** — OT·아키텍처와 공통 예제 첫 추적: CDC 선택 기준, 준실시간 OLAP·SSOT, Iceberg 내부 구조, Explorer로 c/u/d 이력 확인
- **2회차** — PostgreSQL → Debezium → Kafka 수집: WAL·publication·replica identity·snapshot, 이벤트의 key·before/after·op·LSN·tombstone
- **3회차** — Flink → Iceberg Bronze: writer·checkpoint·commit, 개인 도메인·테이블 설계 확정
- **4회차** — Spark SQL Silver: 중복 제거, 키별 최신 상태, MERGE (여기부터 내 도메인)
- **5회차** — dbt Gold: 분석 모델과 데이터 테스트
- **6회차** — 수정·삭제·소급 정정과 증분·재처리, dbt 계약과 OpenMetadata 거버넌스
- **7회차** — Iceberg 유지보수와 성능: 작은 파일, 재작성, 파티션, 전후 측정
- **8회차** — Airflow 연동, 장애 복구, 운영 점검

## 이 저장소 사용법

**처음 받기**

```bash
git clone https://github.com/kim-dabin/de8-commerce-lakehouse-student.git
cd de8-commerce-lakehouse-student
```

**회차마다**

- 회차 자료는 각 수업 전에 `labs/sessionNN/`에 추가하고 Discord로 알립니다. 수업 전에 저장소 폴더에서 `git pull --ff-only`로 최신 자료를 받습니다.
- 그 회차 폴더의 `README.md`가 주 문서입니다. 수업 흐름, 준비할 것, Explorer 예제, 복습 순서가 들어 있습니다. 회차 목록은 [회차별 실습 안내](labs/README.md)에 있습니다.
- 수강생용 슬라이드 PDF는 [`slides/`](slides/README.md)에 회차마다 추가합니다.

**수업 중**

- 120분 = 본편 100분 + 휴식 5분 + 예측·질의 15분입니다.
- 강사가 실행하고 화면을 공유합니다. 결과는 **Lakehouse Explorer**(조회 전용 웹 화면)에서 SQL로 확인합니다.
- 결과를 보기 전에 먼저 예측하고 실제 결과와 대조합니다. 회차 폴더의 워크시트 SQL만 열어 두면 되고, 수업 중에 Docker를 띄우거나 파일을 제출하지 않습니다.

**수업 후 복습**

- 각자의 Docker 환경에서 공통 예제를 직접 실행합니다. 방법은 아래 [개인 환경에서 실행하기](#개인-환경에서-실행하기)와 회차 README의 복습 순서를 따릅니다.
- 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.

**개인 프로젝트 작업**

- 이 저장소의 공통 파일을 그대로 고치면 다음 회차 `git pull`에서 충돌할 수 있습니다. 개인 작업은 별도 브랜치나 복사본에서 합니다.
- 공통 예제 환경과 개인 환경을 한 컴퓨터에서 함께 띄우려면, 별도 clone에서 `.env.isolated.example`을 `.env`로 복사해 프로젝트 이름·포트·볼륨을 분리합니다.

**질문할 때**

- Discord에 마지막으로 실행한 명령, 오류 화면이나 로그, 어디까지 진행했는지를 함께 남깁니다.
- 비밀번호, 클라우드 키, 회사 데이터는 올리지 않습니다.

## 공통 예제

`orders`·`payments`·`refunds` 세 테이블입니다. 결제 100,000원인 주문에 환불을 **20,000원 생성 → 30,000원 정정 → 삭제**합니다. 이 예제에서 삭제는 **환불 철회**를 뜻합니다. 원천 DB에는 현재 행만 남지만 Bronze에는 c·u·d 이력이 모두 남습니다. 이 차이를 Silver와 Gold가 어떻게 해석하는지가 이후 회차의 출발점입니다.

Gold의 `net_paid`는 **주문일 기준 결제 성공액 − 환불 성공액**이며 회계상 매출이 아닙니다.

## 개인 환경에서 실행하기

필요한 것은 Bash, Python 3.9 이상, Docker Engine과 Docker Compose v2입니다. 기준은 Linux ARM64 컨테이너이며, 다른 CPU에서는 이미지 호환성과 실행 성능을 따로 확인해야 합니다. 실행을 확인한 환경은 Linux ARM64 VM(CPU 6개·RAM 13 GiB)입니다. 최소 사양은 아닙니다. 첫 빌드에는 네트워크가 필요합니다. Windows에서는 먼저 아래 [Windows에서 실행하기](#windows에서-실행하기)를 봅니다.

```bash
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
- `stop.sh` 없이 Docker가 꺼진 뒤 `bootstrap.sh`가 `Previous job has no saved stop point`로 멈추면 [stop.sh 없이 꺼졌을 때 복구](docs/operations.md#stopsh-없이-꺼졌을-때-복구)를 따릅니다.
- `.env.example`의 값은 격리된 실습용 기본값입니다. 실제 비밀번호, 클라우드 키, 회사 데이터는 커밋하지 않습니다.
- `down -v`는 모든 실습 데이터를 지웁니다. 일반 종료에는 쓰지 않습니다.
- S3 호환 저장소는 MinIO의 커뮤니티 포크인 [SILO](https://github.com/pgsty/silo) 이미지(버전 고정)를 씁니다. Compose 서비스 이름은 `minio`, 버킷은 `warehouse`입니다.

### Windows에서 실행하기

실행 도구가 모두 Bash 스크립트이므로 Windows에서는 WSL 2의 Ubuntu 안에서 실행합니다.

1. PowerShell에서 `wsl --install`로 WSL 2와 Ubuntu를 설치합니다.
2. Docker Desktop을 설치하고 Settings → General에서 **Use the WSL 2 based engine**을 켭니다. 이어서 Settings → Resources → WSL Integration에서 방금 설치한 Ubuntu를 켭니다.
3. Ubuntu 터미널을 열고 홈 폴더(`~/`) 아래에 저장소를 clone합니다. `C:\`나 `/mnt/c/...` 아래에 두면 파일 공유가 느리고, Windows용 git이 줄끝을 바꿀 수 있습니다.
4. Ubuntu에 기본으로 있는 `python3`과 `curl`을 그대로 씁니다. Python은 3.9 이상이면 됩니다. 아래 명령으로 확인합니다.

   ```bash
   python3 --version; docker compose version
   ```

5. 위의 `cp .env.example .env`부터 같은 순서로 진행합니다.

- 모든 명령은 Ubuntu 터미널에서 실행합니다. PowerShell, 명령 프롬프트, Git Bash에서는 스크립트를 실행하지 않습니다.
- 브라우저는 Windows 쪽에서 `http://localhost:<포트>`로 엽니다. 포트는 `.env`의 `HOST_PORT_*` 값입니다.
- **메모리.** WSL 2는 기본으로 Windows RAM의 일부만 씁니다. 컨테이너가 이유 없이 내려가면(종료 코드 137 등) `%UserProfile%\.wslconfig`의 `[wsl2]` 아래 `memory=` 값을 늘립니다(예: `memory=12GB`). 그다음 PowerShell에서 `wsl --shutdown`을 실행하고 Docker Desktop을 다시 켭니다. 예시 값은 권장값이 아닙니다. 실행을 확인한 환경의 RAM은 위에 적은 13 GiB입니다. `.wslconfig`로 늘릴 수 없으면 아래 [라이트 구성](#라이트-구성--docker-메모리가-4-gb-안팎일-때)을 씁니다.
- **CPU.** Intel·AMD PC는 amd64 이미지를 받습니다. 이 저장소가 쓰는 이미지는 모두 amd64를 배포하지만, x86_64에서 전체 과정을 끝까지 실행해 확인한 적은 아직 없습니다. 막히면 오류 메시지를 스터디 채널에 공유해 주세요.

### 라이트 구성 — Docker 메모리가 4 GB 안팎일 때

RAM 8 GB 노트북처럼 Docker에 4 GB 안팎만 줄 수 있으면 라이트 구성으로 1\~3회차를 복습합니다. 컴포넌트와 실습 명령·결과는 기본 구성과 같습니다. `compose.light.yaml`이 Kafka·Connect 힙과 Flink·Spark·SILO 메모리를 줄이고 컨테이너마다 메모리 상한을 둡니다.

`.env`에 아래 한 줄을 넣으면(`.env.example`에 주석으로 들어 있습니다) `bootstrap.sh`·`stop.sh`·`scripts/lab.sh`가 모두 라이트 구성을 씁니다. 켜거나 끌 때는 먼저 `./scripts/stop.sh`로 멈춥니다. 끌 때는 이 줄을 지우고 다시 `bootstrap.sh`를 실행합니다.

```bash
./scripts/stop.sh                    # 이미 띄운 환경이 있을 때만
echo 'COMPOSE_FILE=compose.yaml:compose.light.yaml' >> .env
./scripts/bootstrap.sh --no-build    # 이미지가 없으면 --build
```

복습에 필요한 서비스만 띄울 수도 있습니다. 처음 한 번은 전체를 띄워 `bootstrap.sh`와 1회차 `demo.sh`를 실행해 둡니다. 예상 메모리는 라이트 구성 기준입니다.

| 범위 | 띄울 서비스 | 되는 명령 | 예상 메모리 |
|---|---|---|---|
| 전체 | 모든 서비스 | `bootstrap.sh`, 1회차 `demo.sh`와 `./labs/session01/lab.sh` 전부, 3회차 Flink → Iceberg Bronze 적재, `verify.sh` | 약 3.2 GB(기본 구성 약 4.6 GB) |
| CDC 구간 | `source-db` `kafka` `connect` `runner` | 2회차 `./labs/session02/lab.sh source-config`·`connector`, `./labs/session02/lab.sh <사례> source-rows`·`kafka`·`parse` | 약 1.0 GB |
| 조회 구간 | `source-db` `catalog-db` `minio` `spark` `runner` | 2회차 `./labs/session02/lab.sh <사례> bronze`, 1회차 `./labs/session01/lab.sh <사례> bronze`·`layers`·`check`·`refresh`, Explorer | 약 1.3 GB(Explorer는 약 0.1 GB 더) |

- 2회차 `./labs/session02/lab.sh fixtures`는 컨테이너 없이 내 컴퓨터의 Python으로 실행합니다.
- 원천을 바꾸는 1회차 `payment`·`refund`·`correction`·`delete`와 `wait`·`collect-check`는 Bronze까지 이어져야 하므로 전체 구성에서 실행합니다.

```bash
./scripts/stop.sh                                           # 전체 구성을 savepoint로 멈춤
./scripts/lab.sh up -d --no-build source-db kafka connect   # CDC 구간
./scripts/lab.sh up -d --no-build source-db spark           # 조회 구간(catalog-db·minio가 함께 뜸)
./scripts/lab.sh up -d --no-build --no-deps runner          # 두 구간 공통, runner만
./scripts/lab.sh stop                                       # 일부만 띄웠을 때 중지
./scripts/bootstrap.sh --no-build                           # 전체 구성으로 돌아가기
```

runner는 Spark·Flink에 묶여 있어 `--no-deps`로 runner만 띄웁니다. Flink가 없으면 `stop.sh`의 savepoint 단계가 실패하므로, 일부만 띄웠을 때는 `./scripts/lab.sh stop`으로 멈춥니다.

## 기본으로 켜 둔 운영 설정

- **Bronze 메타데이터 증가 제한.** Flink Iceberg sink는 새 데이터가 없어도 빈 체크포인트가 일정 횟수 이어지면 빈 commit을 남깁니다. 기본값(10)이면 체크포인트 10초 기준 약 100초마다 snapshot과 metadata.json이 늘어, 오래 켜 둘수록 메타데이터가 쌓입니다. 그래서 Bronze 세 테이블에 아래 속성을 기본으로 넣었습니다.
  - `flink.max-continuous-empty-commits=360`: 데이터가 없을 때 빈 commit은 최대 1시간에 한 번
  - `write.metadata.delete-after-commit.enabled=true`, `write.metadata.previous-versions-max=20`: 이전 metadata.json은 최근 20개만 보관
- **정기 유지보수 스크립트.** `./scripts/maintain.sh`의 기본 동작은 읽기 전용 `status`입니다. `props`(속성 적용), `expire`(snapshot 만료), `orphans`(고아 파일 정리), `all`은 `--apply`를 붙여야 실제로 바꾸고, 붙이지 않으면 계획만 보여 줍니다. 만료·정리는 24시간 이상 지난 것만 대상으로 하고 최근 snapshot 5개는 남깁니다. 결과는 `artifacts/runs/maintenance-*.json`에 남습니다. 원리는 7회차에서 다룹니다.
- **Gold 갱신 주기 30분.** Airflow DAG `lakehouse_refresh`는 30분마다 Silver와 dbt 모델·테스트를 실행합니다. Airflow는 선택 구성이고, DAG는 일시정지 상태로 만들어집니다.

## 디렉터리

| 경로 | 내용 |
|---|---|
| `compose.yaml`, `docker/` | 공통 Docker 실행 환경 |
| `sql/` | 예제 원천 DB |
| `flink/` | Kafka 원문을 Iceberg Bronze에 저장하는 SQL |
| `scripts/` | 기동·중지(`bootstrap.sh`, `stop.sh`), 검증(`verify.sh`), 유지보수(`maintain.sh`), Silver MERGE(`pipeline.py`) |
| `dbt/` | 분석 모델과 데이터 테스트 |
| `airflow/dags/` | 30분 주기 갱신 DAG |
| `governance/`, `compose.governance.yaml` | OpenMetadata 거버넌스(6회차) |
| `tools/explorer/` | Lakehouse Explorer(조회 전용 웹 화면) |
| `labs/` | 회차별 실습 자료 |
| `slides/` | 회차별 수강생용 슬라이드 PDF |
| `examples/` | 내 도메인 연결 예시 |
| `docs/` | 아키텍처·개인 설계서·환경 운영 안내·그림 |

## 참고 문서

- [개인 프로젝트를 포트폴리오로 남기기](docs/portfolio-guide.md)
- [PostgreSQL logical decoding](https://www.postgresql.org/docs/17/logicaldecoding.html)
- [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/3.2/connectors/postgresql.html)
- [Iceberg Flink writes](https://iceberg.apache.org/docs/1.10.0/flink-writes/)
- [Iceberg Flink configuration](https://iceberg.apache.org/docs/1.10.0/flink-configuration/)
- [Iceberg Spark writes](https://iceberg.apache.org/docs/1.10.0/spark-writes/)
- [Iceberg table maintenance](https://iceberg.apache.org/docs/1.10.0/maintenance/)
- [dbt Spark 연결](https://docs.getdbt.com/docs/local/connect-data-platform/spark-setup)
