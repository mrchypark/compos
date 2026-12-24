# 05. 저장소와 배포

- 기준일: 2026-11-11. 현재 Go 서버와 저장소 소스를 기준으로 작성했다.
- 범위: SQLite·embedded Rhiza, canonical schema, backup·export, 객체 저장소, Docker·CI.

## 저장 모드

Rhiza 설정이 없으면 SQLite를 사용한다. direct 모드는 `RHIZA_APP_MODE=direct`와 `RHIZA_DATA_DIR`를 사용한다. operator가 `RHIZA_CLUSTER_UID`를 주입하면 managed 모드로 자동 판별하며, `COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA=true`가 있어야 기동한다. 두 모드 모두 별도 DB 리스너를 열지 않는다. 명시적인 SQLite 경로와 Rhiza 설정을 섞으면 기동을 거부한다. [저장소 설정 검사](../../cmd/server/storage_config.go), [기동 로그](../../cmd/server/main.go)

| topology | 조건 |
|---|---|
| `standalone/sqlite` | Rhiza 설정 없음 |
| `standalone/rhiza` | Rhiza data directory, member 0 또는 1 |
| `ha/rhiza` | Rhiza data directory, member 2 이상 |
| `experimental-unsafe/managed-rhiza` | operator 식별자와 관리형·실험용 설정을 모두 명시한 경우 |

제거된 것은 **Compos 자체 operator**다. [단일 Pod 예시](../../deploy/rhiza-direct/compos.example.yaml)는 operator 없이 StatefulSet으로 배포한다. 반면 [관리형 3 Pod 예시](../../deploy/rhiza-managed/compos.example.yaml)는 별도로 설치한 **Rhiza operator**가 `RhizaCluster`를 관리한다. v0.54.2 CRD의 최소 복제본 수는 3이다. 관리형 예시는 격리 실험 전용이며 자동 복구는 꺼져 있다. [Embedded GuardOnly](../rhiza-operator-integration.md#embedded-guardonly)는 별도 구성이 필요하며, 비동기 복구 시 이미 성공을 응답한 쓰기도 유실될 수 있다.

Rhiza v0.39.0의 고정 비투표 learner는 로컬 읽기와 quorum read barrier를 제공하지만 voter를 늘리지 않으며 선택적 Graph 복제가 아니다. v0.40.0의 압축과 inline archive tail은 신규 클러스터 한정 opt-in이고 v0.54.2에서도 유지된다. 기존 클러스터는 현재 포맷을 보존해야 하며 이전 reader는 새 포맷을 열 수 없다. inline tail은 Local·관리형·learner·reconfiguration·seal/fork·자동 archive GC에서 지원하지 않으므로 Compos에서는 비활성 유지한다. v0.41.0의 managed Graph property index는 선택 사항이며 indexed-recovery 보호 조건이 적용된다. 이 저장소의 관리형 예시는 SQL/KV profile 9를 사용한다.

## Canonical schema

현재 `schema.sql`은 **22개 애플리케이션 테이블**을 선언한다. schema identity는 `compos-go-sqlite-authless-v8`이다. [DDL](../../internal/store/schema.sql#L1), [identity](../../internal/store/store.go#L23)

| 구분 | 테이블 |
|---|---|
| schema·workspace | `schema_metadata`, `workspaces` |
| 객체 정의 | `object_types`, `object_type_schema_revisions` |
| 객체·관계 | `object_instances`, `relation_definitions`, `object_relations`, `relation_cardinality_slots` |
| 필드 보조 | `object_field_index`, `field_sequence_counters`, `generated_field_values` |
| 자동화 | `reactive_rules`, `reactive_rule_revisions`, `adapter_inbound_events`, `reactive_rule_evaluations` |
| 정의·실행 | `spec_revisions`, `command_ledger`, `journal_records`, `activities` |
| 전달·projection | `outbox_events`, `projection_events` |
| workspace 생성 | `workspace_creation_requests` |

다른 schema identity의 기존 DB는 거부한다. v1~v6에서 v7로 바꾸는 자동 migration은 제공하지 않는다. [SQLite identity 검사](../../internal/store/store.go#L150), [Rhiza identity 검사](../../internal/store/rhiza.go#L46)

## 원자성과 멱등성

SQLite Kernel은 command 중복 확인, workspace·precondition 확인, 도메인 변경, command ledger, activities, outbox와 projection event를 하나의 transaction으로 커밋한다. Rhiza는 같은 효과를 하나의 SQL statement batch로 제출하고 64문장을 넘으면 분할하지 않고 거부한다. [SQLite 실행](../../internal/kernel/executor.go#L59), [Rhiza commit](../../internal/kernel/rhiza.go#L499)

Command ledger의 멱등 범위는 `(workspace_id, principal_id, idempotency_key)`다. 같은 key에서 command ID, type, payload hash, target, preconditions, causation 또는 requested actor가 달라지면 `idempotency_conflict`; 완전히 같은 명령은 저장된 receipt를 `duplicate`로 반환한다. HTTP 응답 유실만으로 commit 여부를 단정하지 않는다.

## 읽기 경계

`ReadLocal`, `ReadLinearizable`, bounded snapshot은 Store 수명 동안 일관된 읽기 API를 제공한다. Rhiza에서 read replica 지연과 readiness를 실제 linearizable commit과 혼동하지 않는다. 응답의 `canonical_linearizable` 표기는 source 계약이며 별도 운영 검증 결과가 아니다. [Store 읽기](../../internal/store/read.go#L14)

검색 snapshot은 서버가 sequence와 객체를 여러 `ReadLocal` 호출로 읽으므로 한 시점의 원자적 전체 집합을 보장하지 않는다. [projection snapshot](../../internal/server/server.go#L855)

## Backup

- SQLite `Backup`은 driver online backup을 사용한다. `-backup <path>` 후 서버는 HTTP를 시작하지 않는다. Rhiza 직접 SQLite backup은 지원하지 않는다.
- **기존 non-Local 단일 voter**는 원래 데이터 루트를 유지해야 한다. 빈 디스크 복원과 Local 전환은 금지한다.
- **신규 단일 노드 DR**은 최초 생성부터 `RHIZA_LOCAL=true`(`rhiza.Config.Local=true`), `RHIZA_OBJSTORE_DURABILITY=async`과 독립 객체 저장소를 사용한다. 리스너·멤버십·등록 설정은 두지 않는다. Local은 HA나 중복 기동 방지를 제공하지 않는다.
- 복원 전 기존 작성자와 진행 중인 작업을 완전히 종료하고 재기동을 차단한다. 데이터 루트 자체가 없는 상태에서만 원래 설정과 동일한 아카이브 바인딩으로 `rhiza.Open`을 호출한다. 빈 디렉터리를 미리 만들지 않는다. [단일 노드 복원 테스트](../../internal/store/release_recovery_test.go)
[Backup](../../internal/store/store.go#L258)

## Object store와 peer 설정

direct 모드의 `RHIZA_OBJSTORE_PROVIDER`는 `filesystem`, `s3`(S3 호환), `gcs`, `azure`(Azure Blob Storage) 중 하나다. 파일시스템은 `RHIZA_OBJSTORE_DIR`, 나머지는 `RHIZA_OBJSTORE_BUCKET`이 필요하다. Azure는 저장소 계정과 인증 방식 하나를 지정한다. GCS에서 ADC를 사용하려면 `RHIZA_OBJSTORE_SERVICE_ACCOUNT`를 설정하지 않는다. [공급자별 설정](../rhiza-dr.md#new-installation)

| 설정 경로 | 아카이브 내구성 |
|---|---|
| 신규 direct 단일·다중 멤버 | `RHIZA_PVC_CONFIG`가 없으면 `RHIZA_OBJSTORE_DURABILITY` 기본값은 `async` |
| [단일 노드 DR](../rhiza-dr.md#new-installation) | 최초 기동부터 `RHIZA_OBJSTORE_DURABILITY=async` 명시 |
| [관리형 프로필](../../deploy/rhiza-managed/runtime.example.json) | `Storage.objstore_durability`에 `async` 명시 |

`async` 쓰기 성공 응답은 원격 저장을 보장하지 않는다. 준비를 마친 Local 인스턴스는 정상 종료 시 `syncLocalBackup`을 실행한다. `App.Close()` 오류를 반드시 확인하고 실패하면 원본 데이터 루트를 보존한다. 아카이브에 게시된 데이터만 복원된다. 비정상 종료로 동기화가 생략되면 이미 성공 응답(ACK)을 받은 쓰기도 유실될 수 있다.

direct HA는 `RHIZA_CLUSTER_MEMBERS`로 멤버 목록을 지정하고 공유 객체 저장소와 멤버별 피어 인증을 사용한다.

## Docker와 CI

Dockerfile은 `server` 단일 build target을 제공한다. Go 1.27.5 빌더(`CGO_ENABLED=0 -trimpath -ldflags="-s -w"`, `cmd/server/default.pgo` 자동 PGO 적용)와 `gcr.io/distroless/static-debian12:nonroot` runtime을 사용한다. [Dockerfile](../../Dockerfile#L1)

### 컨테이너 런타임 튜닝 권장

- **PGO**: `cmd/server/default.pgo`가 포함되어 있어 `go build ./cmd/server`는 별도 플래그 없이 `-pgo=auto`로 빌드된다. 갱신은 `go test -run=^$ -bench=BenchmarkServerWorkload -pgo=off -benchtime=5s -cpuprofile=cmd/server/default.pgo ./cmd/server`로 수행한다.
- **`GOMAXPROCS`**: Go 1.27은 Linux cgroup CPU limit을 자동 인식하므로 일반 배포에서는 별도 설정이 필요 없다. 지연 제한이나 고정 코어 격리가 필요할 때만 명시한다.
- **`GOMEMLIMIT`**: 배포별 메모리 limit이 다르므로 이미지에 고정하지 않는다. 운영 환경에서 컨테이너 메모리 limit의 약 `80~90%`(예: `1GiB` limit → `GOMEMLIMIT=850MiB`)로 설정해 OOM kill을 줄인다.
- **`GOGC`**: 기본값 `100`으로 시작한다. `GOMEMLIMIT`을 함께 지정한 상태에서 메모리 여유가 충분하고 GC CPU 비중을 줄이고 싶을 때만 상향(예: `GOGC=200` 또는 `off`)을 검토한다.

`test compos`는 shell syntax·ShellCheck, Go test·vet, Rhiza 3-node script를 수행한다. server 이미지 검증과 선택적 게시는 별도 workflow가 담당한다. [test workflow](../../.github/workflows/test.yaml#L1), [server image workflow](../../.github/workflows/server-ghcr.yaml#L1)

## 검증 상태

Go 전체 테스트와 shell checks를 2026-11-11에 실행해 통과했다. 실제 HA cluster, cloud object storage, fresh-disk ACK recovery와 fencing은 이번 변경에서 검증하지 않았다.
