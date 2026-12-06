# 프로젝트 아키텍처와 공통 예제 관계도

같은 시스템을 데이터 흐름, 저장·메타데이터 관계, 공통 예제 테이블 관계로 나눠 설명한다. PNG는 강의 화면에 사용하고 `.drawio`는 draw.io Desktop 또는 diagrams.net에서 도형·연결선·텍스트를 수정하는 원본으로 사용한다.

## 00. 전체 아키텍처

![전체 아키텍처](00-architecture.png)

저장소 README의 첫 그림이다. 실시간 CDC 수집(1\~3회차), Cold 레이어 · 레이크하우스 SSOT 정본(4\~7회차), 거버넌스 & 운영(6\~8회차), 조회 & Hot 서빙 확장의 네 구역으로 전체 설계를 보여 준다. 편집 원본은 없는 PNG 이미지다.

## 01. 데이터 흐름

![데이터 흐름](01-data-flow.png)

[편집 원본](01-data-flow.drawio)

PostgreSQL 변경을 Debezium이 캡처하고 Kafka에 전달한다. Flink는 원문과 전달 위치를 Bronze에 추가한다. Spark SQL은 키별 최신 버전을 판별해 Silver를 만들고, dbt 모델을 같은 Spark에서 실행해 Gold를 갱신한다.

Bronze는 원천 사실 SSOT, Silver는 엔티티 상태 SSOT, Gold는 비즈니스 지표 SSOT이며 세 계층 모두 Iceberg에 있는 Cold 정본이다. 서로 다른 저장 서버 세 대를 뜻하지 않으며, 파일은 같은 SILO(서비스명 minio)에 저장된다.

위쪽 상자는 실시간 수집 구간(1\~3회차 심화)이다. 1회차는 미리 적재된 세 사례(c/u/d)로 Bronze·Silver·Gold 결과를 Explorer에서 한눈에 대조한다. 맨 아래 "조회 · 소비"는 1회차의 Explorer 대조와, 확장 범위인 Hot 서빙·BI·AI를 함께 가리킨다.

## 02. 저장·메타데이터 관계

![저장·메타데이터 관계](02-storage-metadata.png)

[편집 원본](02-storage-metadata.drawio)

Flink와 Spark가 같은 JDBC Catalog와 SILO(서비스명 minio)를 사용한다. Catalog는 테이블의 metadata.json 위치를 관리한다. 실제 metadata, manifest와 Parquet 파일은 SILO의 warehouse bucket에 저장된다. 그림 안의 "MinIO" 표기는 같은 저장소(서비스명 minio)를 가리킨다. JDBC 요청과 S3 파일 접근을 각각 표시했다.

화살표는 엔진이 접근하는 대상을 가리킨다. 조회 응답이나 모든 파일의 이동 방향을 뜻하지 않는다. Flink의 checkpoint·savepoint는 별도 flink-state 볼륨에 저장된다. dbt는 Thrift SQL로 Spark에 실행을 요청한다.

## 04. 공통 예제 테이블 관계와 삭제 규칙

![공통 예제 테이블 관계](04-common-example-erd.png)

[편집 원본](04-common-example-erd.drawio) · [FK와 CDC 삭제 동작 설명](../common-example-relationships.md)

원천 PostgreSQL의 `orders` → `payments` → `refunds` 관계다. 각 관계는 부모 1건에 자식 0건 이상을 허용한다. 관계선은 FK 관계이며 CDC 데이터 흐름을 뜻하지 않는다. 현재 두 FK는 `ON DELETE NO ACTION`이므로 참조하는 자식이 있는 부모 삭제는 거부된다. 원천에서 성공·커밋된 삭제도 현재 Bronze에서는 `d` 이벤트 추가로 보관하며 이전 이력은 유지한다.

## 그림과 편집 원본

`compose.yaml`, `flink/ingest.sql.template`, `spark/start-thrift.sh`, `scripts/pipeline.py`, `scripts/runner_api.py`, `airflow/dags/lakehouse_refresh.py`를 읽고 구성에 맞춰 작성했다. 그림은 설정과 수업 진행 방식에 따른 구조를 표현한다.

편집 원본에는 개별 도형과 연결선이 들어 있어 draw.io에서 내용을 수정할 수 있습니다.

재생성에 사용하는 YAML 명세도 [specs](specs/)에 보관합니다.
