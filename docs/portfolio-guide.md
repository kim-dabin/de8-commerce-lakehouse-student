# 개인 프로젝트를 포트폴리오로 남기기

[개인 프로젝트 설계서](project-template.md)에 적은 내용과 실행 결과를 GitHub 포트폴리오와 면접 설명으로 옮기는 방법이다. 다른 분야에서 데이터 엔지니어링으로 옮겨 가는 경우를 기준으로 쓴다. 읽는 사람은 도구 목록보다 "왜 이렇게 만들었고, 맞는지 무엇으로 확인했는가"를 본다. 그래서 설계 이유와 실제 숫자를 한 문서에 함께 남긴다.

## 무엇을 남기나

포트폴리오 저장소의 README는 설계서의 순서를 그대로 따르면 된다. 설계서의 각 칸이 README의 어느 부분이 되는지는 아래와 같다.

| 설계서 칸 | 포트폴리오 README의 부분 | 남길 것 |
|---|---|---|
| 내가 확인하려는 변화 | 첫 단락: 왜 만들었나 | 도메인과 이용자, 지금보다 빨리 알아야 하는 상황, 배치가 아니라 CDC를 고른 이유 |
| 원천 모델 | 원천 테이블 | 테이블마다 PK·FK, 수정·삭제가 실제로 일어나는 테이블과 삭제의 의미, ERD 그림 한 장 |
| 데이터 흐름 | 아키텍처 그림 | 원천 → Debezium → Kafka → Flink → Bronze → Silver → Gold 그림, Bronze 원문 한 건, Silver 키와 최신 버전 판별 기준 |
| 검증 시나리오 | 검증 결과 | 신규·수정·삭제·재전달마다 기대값과 실제값, 대조에 쓴 SQL이나 명령 |
| 개선 전후 | 측정과 개선 | 바꾼 설정, 측정 조건, 전후 숫자 |
| 제출물 | 실행 방법·장애 기록 | 처음 받은 사람이 따라 할 실행 순서, 아래 형식의 장애 대응 기록 |

- 검증 결과에는 실제 숫자를 적는다. "정상 동작함"보다 "Bronze 37행, 중복 0, Kafka 끝 offset과 일치, 원천 → Bronze 4,812 ms"가 설득력이 있다.
- 숫자 옆에는 측정 조건(데이터 건수, checkpoint 주기, 실행한 환경)을 함께 적는다. 한 번 잰 값을 서비스 지연 목표처럼 쓰지 않는다.
- 아키텍처 그림은 [그림 안내](diagrams/README.md)의 편집 원본(`.drawio`)을 복사해 내 테이블 이름으로 고쳐 쓰면 된다.

## 숫자를 어디서 얻나

아래 명령과 Explorer 예제는 모두 이 저장소에 있다. 공통 예제(`orders`·`payments`·`refunds`)를 대상으로 하므로, 내 테이블은 같은 SQL을 Explorer **SQL** 탭에 붙여 넣고 테이블 이름(`lake.bronze.<내 테이블>`)과 키 조건만 바꿔 실행한다. Explorer는 조회 문장만 실행한다.

| 남길 숫자 | 얻는 방법 | 보는 값 |
|---|---|---|
| 구간별 지연(ms) | `./labs/session03/demo.sh`의 4/4 단계, `./labs/session03/lab.sh <키> latency` | `source_to_debezium_ms`, `debezium_to_kafka_ms`, `kafka_to_flink_ms`, `flink_to_commit_ms`, `source_to_commit_ms` |
| 여러 번 잰 지연의 분포 | `demo.sh`를 여러 번 실행한 뒤 Explorer `3회차 · 새 사례 구간별 지연 · demo.sh가 만든 s03- 키` | 최근 10건의 `source_to_commit_ms`가 흩어진 범위 |
| commit 전에는 보이지 않던 시간 | Explorer `3회차 · 기록 시각과 commit 시각 · commit 전에는 보이지 않음` | `written_but_not_visible_ms` |
| Flink job과 checkpoint | `./labs/session03/lab.sh job`, `./labs/session03/lab.sh checkpoints` | job 상태, checkpoint 주기, `checkpoint_counts` |
| Bronze commit 이력 | `./labs/session03/lab.sh commits refunds`, Explorer `3회차 · 세 테이블 commit 수 · 데이터 commit과 빈 commit` | 최근 snapshot, commit을 만든 checkpoint ID, 데이터 commit과 빈 commit 수 |
| 행 수와 offset 대조 | Explorer `2회차 · 토픽별 offset 범위와 Bronze 행 수` | `bronze_rows`, `distinct_positions`, `first_offset`, `last_offset`, `offsets_not_in_bronze` |
| 삭제와 tombstone | Explorer `2회차 · 삭제 이벤트 다음 offset · tombstone 자리`, `2회차 · Bronze 토픽별 op 분포 · r/c/u/d` | op별 건수, 삭제 뒤 비어 있는 offset |
| 수정·삭제가 분석 결과에 반영됐는지 | `./scripts/verify.sh` | 기대값과 실제값 비교 결과 |

offset 대조는 [환경 운영 안내의 복원 뒤 확인](operations.md#4-복원-뒤-확인)에 있는 표대로 읽는다. 중복은 `bronze_rows`와 `distinct_positions`가 같은지, 끝까지 읽었는지는 `last_offset`과 Kafka 끝 offset을, 중간 빠짐은 `offsets_not_in_bronze`와 삭제 이벤트 수를 비교한다. README에는 이 세 비교의 결과를 표 한 개로 남긴다.

Silver(4회차)와 Gold는 아직 다루지 않았다. 이후 회차에서 키별 최신 상태와 지표 테스트 결과가 생기면 같은 표에 행을 더한다.

## 장애 대응 기록 남기기

실습 중에 멈추거나 어긋난 일은 지우지 말고 기록으로 남긴다. 면접에서 가장 자주 이어지는 질문이 "문제가 생겼을 때 어떻게 했나"이다. 한 건마다 아래 네 줄로 적는다.

```text
증상:   무엇이 일어났나. 실행한 명령과 오류 메시지를 그대로 옮긴다.
원인:   무엇으로 원인을 찾았나. 본 로그·상태·파일과 거기서 확인한 사실.
복구:   어떻게 복구했나. 실행한 명령을 순서대로.
확인:   중복·빠짐이 없다는 것을 무엇으로 확인했나. 대조한 숫자.
```

예를 들어 `stop.sh` 없이 Docker가 꺼진 뒤라면 아래처럼 된다. 절차는 [stop.sh 없이 꺼졌을 때 복구](operations.md#stopsh-없이-꺼졌을-때-복구)에 있다.

```text
증상:   bootstrap.sh가 "Previous job has no saved stop point"로 제출을 거부했다.
원인:   jobs/overview가 빈 목록이었고 .runtime/flink-state.json에 savepoint 경로가 없었다. JobManager가 꺼지며 job이 사라졌다.
복구:   이전 job id 폴더에서 _metadata가 있는 마지막 chk-N을 골라 savepoint 경로로 적고 bootstrap.sh를 다시 실행했다.
확인:   ./labs/session03/lab.sh job의 restored=1, 토픽별 bronze_rows = distinct_positions, last_offset = 끝 offset − 1, offsets_not_in_bronze = 삭제 이벤트 수.
```

"RUNNING이 됐다"는 확인이 아니다. 확인 줄에는 대조한 숫자를 적는다.

## 면접 1분 설명 틀

네 문장에 숫자를 채운다. 앞에 이전 직무 경험을 잇는 문장 하나를 둔다.

```text
(이전 경험)  ________에서 ________을 다뤄 봤기 때문에, ________ 문제를 데이터 쪽에서 풀어 보고 싶었습니다.
             예: 백엔드에서 트랜잭션을 다뤄 봤기 때문에 / 모델 학습 데이터를 준비해 봤기 때문에

1. 왜 CDC인가     ________는 하루 한 번 배치로는 ________을 늦게 알게 되어, 원천 DB 변경을 WAL에서 바로 받는 CDC를 골랐습니다.
2. 수정·삭제      수정은 같은 키의 변경 중 LSN이 가장 큰 버전(같으면 Kafka offset이 큰 것)을 현재 상태로 골랐고, 삭제는 행을 지우지 않고 삭제 표시로 남겼습니다.
                  DELETE 뒤에 오는 tombstone은 Bronze에 저장하지 않으므로, 그 offset이 비는 것을 정상으로 보고 대조했습니다.
3. 맞는지 확인    Kafka offset ________개와 Bronze ________행을 토픽별로 대조해 중복 0, 빠짐 0을 확인했고, 장애 뒤에도 같은 대조를 했습니다.
4. 지연           원천 커밋부터 Bronze에 보이기까지 ________ms였고, 대부분은 Flink → commit 구간, 즉 checkpoint를 기다리는 시간이었습니다.
```

- 2번의 키별 최신 버전과 삭제 표시는 4회차 Silver에서 구현한다. 그 전에는 Bronze에 c·u·d 이력이 모두 남는다는 것까지 말한다.
- 4번은 실제로 잰 구간을 말한다. 지연이 길었던 구간이 다르면 그 구간과 이유를 말한다.
- 1분을 넘기면 자르고, 이어지는 질문에서 장애 대응 기록으로 넘어간다.

## 올리면 안 되는 것

- **회사 데이터와 실제 개인정보.** 이전 직장의 테이블, 고객 이름·연락처·주소, 실제 거래 기록을 올리지 않는다. 샘플 데이터는 직접 만든 가짜 데이터로 쓴다. 공통 예제처럼 `s03-` 같은 접두사를 붙인 키와 만든 금액이면 충분하다.
- **비밀번호와 키.** `.env`의 비밀번호, 클라우드 키, 토큰은 커밋하지 않는다. `.env.example`의 값은 격리된 실습용 기본값이며, 실제 값을 넣었다면 그 파일도 올리지 않는다. 한 번 커밋한 비밀값은 지워도 이력에 남으므로 커밋 전에 확인한다.
- **내부 시스템 이름.** 이전 회사의 서비스·DB·서버·사내 도구 이름, 내부 URL을 쓰지 않는다. "주문 서비스 DB"처럼 일반 이름으로 바꾼다.
- **로그와 화면의 흔적.** 오류 로그나 캡처 화면에 경로·호스트 이름·계정이 남아 있으면 가린다.

## 공개 전 체크리스트

- [ ] README 첫 단락만 읽어도 누가 어떤 판단에 쓰는 데이터인지, 왜 CDC인지 알 수 있다.
- [ ] 원천 테이블마다 PK와 삭제의 의미가 적혀 있고, 수정·삭제가 일어나는 테이블이 하나 이상 있다.
- [ ] 검증 결과에 기대값과 실제값, 대조에 쓴 SQL이나 명령이 함께 있다.
- [ ] 지연 숫자 옆에 측정 조건(건수, checkpoint 주기, 환경, 측정 횟수)이 있다.
- [ ] 장애 대응 기록이 한 건 이상 증상·원인·복구·확인 네 줄로 있다.
- [ ] 처음 받은 사람이 README의 실행 순서만으로 따라 할 수 있다.
- [ ] 데이터는 직접 만든 가짜 데이터이고, 회사 데이터·개인정보·내부 시스템 이름이 없다.
- [ ] `.env`와 비밀번호·키가 커밋 이력에 없다(`git log -p`로 확인).
