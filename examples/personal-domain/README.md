# 개인 상품·가격 도메인 연결 예시

**공통 예제를 먼저 끝까지 실행한 환경에서, 별도 브랜치나 복사본에 적용합니다.** 공통 환경의 데이터와 상태를 보존한 개인 실행 환경을 준비합니다. 같은 컨테이너·볼륨·포트를 공유하는 worktree만 추가하는 것으로는 실행 환경이 분리되지 않습니다.

이 예시는 `products`와 `price_offers`를 원천부터 dbt까지 연결할 때 고칠 곳을 보여 줍니다. 공통 주문·결제·환불 수집은 유지합니다. 현재 파일들은 적용용 조각이며 공통 파일에 자동 반영되지 않습니다. 코드 주석의 삽입 위치와 [체크리스트](CHECKLIST.md)를 함께 읽습니다.

원천부터 Silver까지(적용 순서 1\~4, 6\~8)는 격리 환경에서 실행해, 아래 표의 Bronze `price_offers` 누적 행(3·4·5·6)과 Silver 행(3행, 삭제 단계에서 OF-002만 삭제 표시)이 같게 나오는 것을 확인했습니다. 단계별 실제 값은 [4회차 README의 시나리오](../../labs/session04/README.md#시나리오-실제-값--price_offers-키-하나)에 있습니다. dbt(5번)와 fct·마트 값은 아직 실행해 확인하지 않은 기대값입니다. 로컬 정적 테스트와 SQLite 계산 검증은 PostgreSQL CDC·Flink·Spark·dbt 실행을 대체하지 않습니다.

## 적용 순서

모든 명령은 저장소 루트에서 실행합니다. 원천 SQL은 아래처럼 실행하며 `ON_ERROR_STOP`으로 오류 시 중단합니다.

```sh
./scripts/lab.sh exec -T source-db psql -v ON_ERROR_STOP=1 -U source -d app < examples/personal-domain/01-source-tables.sql
```

1. `01-source-tables.sql`을 읽고 개인 복사본의 `sql/01-source.sql`에 DDL·replica identity·publication 확장을 반영합니다. 이미 초기화된 DB에는 init SQL 변경이 다시 실행되지 않으므로 위 명령으로 적용합니다. 빈 두 테이블이 publication `cdc_lab`에 포함되는지 확인합니다. 기존 publication을 다시 만들지 않습니다.
2. `02-connector-topics.txt`의 지정 항목을 `scripts/configure.py`와 `scripts/bootstrap.sh`에 반영합니다. 파일 전체를 셸로 실행하지 않습니다. 마지막 토픽 생성 루프만 실행해 두 토픽을 단일 파티션으로 준비합니다. 아직 시작 데이터를 넣지 않습니다.
3. `03-flink-bronze.sql`의 DDL 두 개를 `kafka_events` 앞에 넣고, 기존 `topic-pattern`을 교체하고, INSERT 두 개를 기존 statement set 안에 넣습니다. 독립 실행 SQL 파일이 아닙니다. 공통 Bronze와 같은 열과 속성을 사용합니다.
4. `04-silver-models.py`의 두 항목을 `scripts/pipeline.py`의 `MODELS` 딕셔너리 안에 넣습니다. 파일 자체를 실행하지 않습니다. 기존 `refresh()`가 DDL·형 변환·MERGE를 생성합니다. `price`는 BIGINT, 업무 키는 `offer_id`입니다. 내 테이블의 키가 여러 컬럼이면 `(("seller_id", "product_id"), {...})`처럼 튜플로 적습니다. 원천부터 Silver까지 따라 할 수 있는 복합 키 선택 예시는 [`composite-key/`](composite-key/README.md)에 있습니다. 삭제 행은 Silver에 남고 `is_deleted=true`가 됩니다. 단일 원천·토픽별 단일 파티션과 LSN 우선, offset 보조 순서를 유지합니다.
5. `05-dbt/sources-additions.yml`의 `tables` 두 항목만 기존 `dbt/models/sources.yml`의 `silver.tables` 목록에 합칩니다. 같은 이름의 `silver` 소스를 중복 선언하지 않습니다. `05-dbt/models/silver/`·`gold/` 파일을 대응하는 `dbt/models/` 디렉터리로, `05-dbt/tests/` 파일을 `dbt/tests/`로 복사합니다. 예시에는 프로젝트 설정 파일이 없으며 기존 프로젝트의 Iceberg table·스키마 설정을 사용합니다.
6. 아래 계획된 작업 그래프 변경 절차로 수집을 재개합니다. `bootstrap.sh`는 RUNNING 작업이 있으면 재제출하지 않으며, 단순 `ingest-restart.sh`는 이전 savepoint 복원을 시도합니다. sink 두 개를 추가하므로 이 예시는 savepoint로 정지한 뒤 저장된 그룹 offset에서 새 그래프를 시작합니다. 실행 환경에서 offset 연속성과 기존 토픽의 중복 여부도 확인합니다.

```sh
./scripts/lab.sh exec -T runner python scripts/flink_state.py stop
./scripts/lab.sh exec -T runner python scripts/configure.py
./scripts/lab.sh exec -T runner python scripts/flink_state.py prepare --fresh-state
./scripts/lab.sh exec -T jobmanager /opt/flink/bin/sql-client.sh -f /workspace/.runtime/submit.sql
./scripts/lab.sh exec -T runner python scripts/flink_state.py check
```

Flink 화면에서 새 sink 두 개, 실패 없는 완료 checkpoint, Kafka source의 새 토픽 구독을 확인합니다. 커넥터 상태도 `RUNNING`이어야 합니다. 오류가 있으면 데이터를 넣지 않고 로그와 직전 offset을 확인합니다. 기존 checkpoint·snapshot·볼륨을 삭제하지 않습니다. 이 그래프 전환과 상태 호환성은 실행 확인 전입니다.

7. 준비가 끝나면 `06-seed-create.sql`을 위와 같은 psql 명령으로 **한 번** 실행합니다. 빈 테이블을 먼저 연결했으므로 신규 INSERT의 `op=c`를 관찰합니다. 기존 커넥터의 `snapshot.mode=initial`이 나중에 추가한 테이블을 재스냅샷한다고 가정하지 않습니다. PK 충돌 시 재실행을 멈추고 이전 적용 여부를 확인합니다.
8. `07-change-scenarios.sql`은 단계별로 복사해 실행합니다. 파일 전체를 한 번에 실행하면 중간 상태를 검증할 수 없습니다. 가격 UPDATE → 상태 UPDATE → DELETE마다 아래 확인 순서를 반복합니다.

## 단계마다 확인하는 순서

1. 원천 조회로 값·행 수를 확인합니다. `price_offers`는 시작 시 3행, 가격 변경과 판매 중지 후에도 3행, 삭제 후에는 2행입니다.
2. Kafka 원문에서 `op`와 before/after를 확인합니다. 판매 중지는 `u`와 `after.status=stopped`, 삭제는 `d`와 `after=null`입니다. 뒤따르는 null tombstone은 Bronze 행 수에 포함하지 않습니다.
3. Bronze에서 해당 키·op·offset과 누적 건수를 확인합니다. Flink가 RUNNING이어도 commit이 끝나지 않았을 수 있으므로 기대 이벤트가 보일 때까지 기다립니다.
4. `./scripts/lab.sh exec -T runner python scripts/pipeline.py`로 Silver MERGE와 dbt build·테스트를 수행합니다. `--wait`의 공통 최소 건수 검사는 새 테이블의 준비 완료를 증명하지 않습니다.
5. [08-verify-layers.sql](08-verify-layers.sql)의 조회를 각각 실행하고 아래 기대값과 대조합니다. 모든 dbt 테스트의 성공 여부도 기록합니다.

조회 명령 예시는 다음과 같습니다. SQL 파일은 Spark 조회용 참고이며 원천 psql에서 실행하지 않습니다.

```sh
./scripts/lab.sh exec -T runner python scripts/pipeline.py --sql "SELECT * FROM lake.gold.mart_product_lowest_price ORDER BY product_id"
```

| 단계 | 원천 제안 상태 (가격/상태) | Bronze products / price_offers 누적 행 | Silver price_offers | fct 제안 수 | PD-001 최저가 / 판매 중 제안 수 |
|---|---|---|---|---|---|
| 시작 INSERT(c) | OF-001 10000/active, OF-002 12000/active, OF-003 14000/active | 2 / 3 | 3행, 삭제 0 | 3 | 10000 / 3 |
| 가격 UPDATE(u) | OF-001만 9000/active | 2 / 4 | 3행, 삭제 0 | 3 | 9000 / 3 |
| 판매 중지 UPDATE(u) | OF-001만 9000/stopped | 2 / 5 | 3행, 삭제 0, 중지 행 유지 | 3 | 12000 / 2 |
| 제안 DELETE(d) | OF-002가 없어지고 OF-001·OF-003이 남습니다 | 2 / 6 | 3행, OF-002만 삭제 표시 | 2 | 14000 / 1 |

각 행에서 변경하지 않은 값은 이전 단계와 같습니다. PD-002는 모든 단계에서 `lowest_price=NULL`, `active_offer_count=0`입니다. 마트는 상품당 1행으로 총 2행입니다. Bronze 건수는 빈 개인 테이블에 시작 데이터를 한 번 넣고 각 변경을 한 번 수행한 경우입니다. 재전달·다른 입력이 있으면 topic/partition/offset별 기록을 비교합니다.

`fct_price_offer`는 중지 제안을 보존합니다. 마트에서만 `status='active'`로 필터링합니다. singular 테스트는 Silver 원천 상태에서 독립적으로 최저가를 계산하여 누락·추가 상품, null 가격, 중지·삭제된 최저가의 잔존을 검증합니다. 이 예시의 관계 테스트는 상품이 삭제되지 않는 시나리오를 전제로 합니다. 자기 도메인에 상품 삭제가 있다면 제안의 참조 무결성 정책도 정합니다.

## 코드 메타데이터와 카탈로그

모델·컬럼 정의, 모델 계약, 테스트, 모델 역할 메타(`config.meta.role`)는 코드(dbt yml)가 정본입니다. 도메인, 용어집, 지표(Metric) 정의, 비즈니스 오너·기술 오너, 컬럼 리니지는 카탈로그(OpenMetadata)가 정본입니다. 오너십은 카탈로그에서 관리하므로 dbt `meta`에는 기록하지 않습니다. 로컬 테스트는 모든 모델의 계약 강제와 허용된 역할을 확인하고, dbt `meta`에 오너십 키가 있으면 실패합니다.

## 로컬 검증

```sh
python3 -m unittest discover -s scripts/tests
python3 -m unittest discover -s examples/personal-domain/tests
```

기존 PyYAML을 사용합니다. `connection-anchors.json`과 체크리스트의 검색 문자열이 실제 공통 코드에서 사라지면 테스트가 실패합니다. 자기 도메인에 맞춰 적용한 복사본에서는 검색 문자열을 새 코드에 맞게 검토합니다. 테스트를 통과시키기 위해 사라진 연결 지점을 근거 없이 제거하지 않습니다.
