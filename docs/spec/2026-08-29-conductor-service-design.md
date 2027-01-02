# Conductor 서비스 상세 설계 — 2026-08-29 제안

## v0.13.0 현행 계약

[실행 예제](../../README.md#run-and-read-an-execution)와 [API 목록](../../README.md#general-http-api)이 현재 연동 기준이다.
아래 설계안의 구조체·상태·메시지는 설계 의도를 설명하며 그대로 전송할 요청이나 설치 절차가 아니다.

- `POST /v1/workspaces/{workspace}/executions`에서는 `handler`, `handler_version`, `operation`을 쓴다.
  [요청 디코더](../../internal/executions/executions.go)는 `handler_key`와 `operation_key`도 별칭으로 받는다.
  이벤트 배치는 같은 워크스페이스 경로의 `events`로 제출한다.
- [동적 핸들러 등록](../../cmd/conductor/http_handlers.go)에서 받는 `kind`는 `starlark`, `djs`, `wasm`이다. 등록은 워크스페이스별 `handlers` 또는 `functions` API를 사용한다.
  구형 스크립트 VM과 그 바이트코드 캐시는 8월 제안이다.
- 일반 HTTP 서버는 실행·등록·워커 요청을 자체 인증하지 않는다. [접근 보호](../../README.md#quick-start)는 등록과 워커 경로에도 필요하다.
  연결 정보를 직접 보관하던 안 대신 [커넥터 자격증명 전달](../credential-provider-execution.md)과
  [실행 시도별 위임 인가](../delegated-check.md)를 구분한다.

## 8월 설계안: 한 번에 한 작업

[전체 설계 개요](./2026-08-29-workflow-execution-system-overview.md)에서 정한 경계는
`Execution Request → Executable Handler`다. 호출자는 실행 준비가 끝난 작업 한 건을 넘긴다.
일반 함수와 커넥터에 같은 시도·리스·재시도 규칙을 적용한다. 업무 단계와 다음 작업은 결정하지 않는다.

## 소유하는 상태

```text
execution request
execution
attempt
lease / fencing token
heartbeat
retry timer
handler manifest
connector manifest
connection / encrypted credential
polling cursor / webhook subscription
execution callback delivery
ingress event delivery
idempotency claim
```

Conductor는 workflow definition, workflow instance, Task graph와 business record를 저장하지 않는다.

## 당시 제안한 Go 패키지 경계

```text
cmd/conductor
internal/
  executions/    request, execution, attempt, terminal result
  handlers/      executable handler interface와 registry
  connectors/    connector SDK, manifests, provider adapters
  connections/   OAuth와 encrypted credential
  callbacks/     execution 결과를 호출자에게 전달
  persistence/   내장 저장소 어댑터
  storage/       replicated execution state와 schema
```

처음에는 단일 실행 파일과 내장 저장소로 시작하고 격리·확장이 필요할 때 커넥터 프로세스나 브로커를 분리하는 안이었다.

## Execution 계약

실행 요청의 개념 모델:

```go
type ExecutionRequest struct {
    ExecutionRequestID string
    WorkspaceID        string
    WorkflowKey        string
    WorkflowVersion    uint64
    WorkflowInstanceID string
    TaskID              string
    NodeKey             string

    HandlerKey     string
    HandlerVersion string
    OperationKey   string
    ConnectionID   string

    Actor      Actor
    Input      json.RawMessage
    Timeout    time.Duration
    Retry      RetryPolicy

    CorrelationID string
    CausationID   string
    IdempotencyKey string
}
```

Conductor가 workflow 식별자를 받는 이유는 관측과 감사 문맥을 보존하기 위해서다. 이를 근거로 workflow graph를 조회하거나 다음 node를 선택하지 않는다.

설계 목표:

- 동일 `execution_request_id`는 하나의 논리 execution에 결합한다.
- handler/version/operation과 retry policy를 execution 생성 시 고정한다.
- attempt마다 fencing token을 부여한다.
- timeout, retry backoff, stale completion 거부와 crash recovery를 내구성 있게 처리한다.
- terminal result를 at-least-once callback으로 전달한다.

이벤트 어댑터는 배치의 각 이벤트에서 `data._execution.workspace_id`와 `execution_request_id`를 확인한다.
이름을 기본 핸들러와 작업으로 쓰되 명시된 버전·연결·액터·실행 정책을 반영하고,
`_execution`과 `subject_ref`는 입력에서 분리해 문맥과 참조로 보존하는 안이었다.

## Handler 모델

```go
type Handler interface {
    Manifest(context.Context) (HandlerManifest, error)
    Execute(context.Context, HandlerRequest) (HandlerResult, error)
}
```

Handler는 workflow DB나 attempt 상태를 직접 수정하지 않는다. 결과 또는 구조화된 오류만 반환하고 execution/taskmanager가 상태 전이를 수행한다.

### 호출자가 지정하는 실행 대상

Conductor에 별도 바인딩 테이블이나 그래프 해석기를 두지 않는다.
`native`는 버전이 고정된 로컬 또는 외부 핸들러로, `connector`는 `connector.invoke`와 작업·연결·입력으로 표현한다.
`kernel_command`처럼 실행기에 위임하지 않는 명령과 `workflow`·`composite` 그래프 자체는 요청 대상이 아니다.
단일 프로세스에서 원자적으로 끝나는 복합 연산이라면 하나의 버전 고정 핸들러로 묶을 수 있다.

### Local Handler

같은 Conductor 서버에서 실행하는 일반 Go 코드다.

예:

```text
estimate.calculate_total
document.render_pdf
payload.transform
schema.validate
archive.compress
```

Local handler에도 다음 규칙이 적용된다.

- 명시적 input/output schema
- versioned manifest
- timeout과 cancellation
- idempotency contract
- resource limit
- 구조화된 오류
- 민감 입력/output redaction

즉 “커넥터가 아닌 코드”는 예외 경로가 아니라 기본 handler다.

### 초기 동적 핸들러 구상

런타임에 추가해야 하는 변환 함수는 스크립트 소스를 `handler_key@version`으로 컴파일해
기존 Local Handler 계약에 등록한다. 소스는 `input` 전역을 읽고 `output` 전역을
설정하며, 실행마다 전용 VM과 복제된 전역 상태를 사용한다. 파일 import와 OS/프로세스
모듈은 허용하지 않고, 호스트 sleep처럼 취소할 수 없는 blocking 모듈도 허용하지 않는다.
소스 크기·프레임·스택 상한과 context 취소를 적용한다.

등록을 인증된 경로로 제한하고 정의·소스·해시를 보관하되 바이트코드는 재생성 가능한 캐시로 보았다.
재시작 시 `source_sha256`, `bytecode_sha256`, 컴파일러·런타임 ABI와 허용 모듈·자원 정책이 일치하면
전역 바인딩을 복원하고, 아니면 원본을 재컴파일한다. 강한 CPU·메모리 격리가 필요한 코드는 별도 샌드박스 대상이다.

### Connector Handler

내부·외부 서비스 API를 호출한다.

```text
connector.invoke
  connector: business
  operation: business.records.get

connector.invoke
  connector: mail
  operation: mail.messages.send
```

Connector handler가 공통으로 처리하는 것:

- connection resolve
- credential injection
- provider request/response normalization
- pagination
- rate limit와 provider error classification
- token refresh callback
- operation별 idempotency 전달

### Agent Handler

bounded agent 실행을 담당할 수 있다.

```text
agent.run
agent.evaluate
```

지침과 컨텍스트는 호출자가 제공하고 실행기는 추적 정보와 결과 참조를 돌려준다. 도구 호출에도 같은 핸들러 계약을 적용하는 안이다.

## Handler manifest

```json
{
  "handler_key": "estimate.calculate_total",
  "version": "2",
  "input_schema": {},
  "output_schema": {},
  "default_timeout_seconds": 10,
  "default_retry_policy": {
    "max_attempts": 1
  },
  "idempotency": "pure",
  "resource_class": "small"
}
```

Manifest 변경은 새 version으로 등록한다. 이미 생성된 execution은 live default 변경으로 재해석하지 않는다.

## Connector와 Connection

커넥터는 메일 API 같은 기능 집합, 작업은 메시지 전송 같은 개별 호출, 연결은 특정 주체가 승인한 계정과 권한을 뜻한다.

당시 직접 보관을 검토한 상태:

- workspace와 owner scope
- connector/provider account identity
- encrypted token 또는 API key
- granted scopes
- refresh metadata
- polling interval/cursor
- webhook subscription/expiry
- enabled, disabled와 health

토큰과 키는 애플리케이션에서 암호화하고 마스터 키는 저장소 밖에서 주입하는 안이었다.
OAuth 리다이렉트는 `state`로 원래 요청과 연결하고, API 키·Basic 인증 등도 같은 암호화 레코드로 관리하려 했다.

## 업무 API 연동

내장 `business` 커넥터는 `/v1/connector/objects/*`와 `/v1/connector/operations/*`로 한정한 어댑터다.
임의 URL을 중계하지 않는다. 사용자별 OAuth 연결 대신 서비스 식별자와 위임 액터를 구분해 전달하고,
실행 문맥은 `X-Conductor-*` 헤더와 본문이 있는 경우 `context`에 담는 안이었다.
대상은 `object_key`로 구분하며 직접 데이터베이스에 접근하지 않는다.

초기 operation:

```text
business.objects.get_schema
business.records.get
business.records.list
business.records.create
business.records.update
business.records.delete
business.operations.invoke
```

상태 전이, 승인, 발행 같은 변경은 `operations.invoke`를 우선한다. Conductor는 대상 API의 권한이나 precondition을 대신 판정하지 않는다.

요청 문맥:

```text
Conductor service identity
workspace_id
actor_type + actor_id
workflow_key + workflow_version
workflow_instance_id + task_id
execution_request_id + execution_id + attempt_id
correlation_id + causation_id
idempotency_key
```

## 오류와 재시도

공통 오류 분류:

```text
rate_limited
auth_expired
permission_denied
validation_failed
not_found
schema_changed
conflict
retryable
permanent
```

책임:

- handler/connector는 오류 사실, safe detail과 retry hint를 반환한다.
- execution engine은 attempt 수, backoff, timeout과 terminal failure를 결정한다.
- `permission_denied`, `validation_failed`, `idempotency_conflict`는 기본적으로 재시도하지 않는다.
- provider `Retry-After`는 정책 입력이지 retry owner가 아니다.
- 재시도에서도 같은 논리 side effect에는 안정적인 idempotency key를 전달한다.

## Lease와 실행 상태

최소 상태:

```text
queued
leased
running
retry_wait
succeeded
failed
cancelled
```

Poll/worker 경계가 필요할 경우:

```text
poll
heartbeat
complete
fail
```

초기 in-process handler도 같은 내부 protocol을 사용한다. 외부 worker가 필요할 때 transport만 HTTP로 확장하고 상태 모델은 바꾸지 않는다.

Conductor의 sleep은 retry timer나 실행 내부 delay에 한정한다. 사람 대기, SLA 대기, 다음 업무 단계 시각 같은 business wait는 실행 범위 밖이다.

## Execution callback

Terminal callback:

```json
{
  "callback_id": "cb_01",
  "execution_request_id": "er_01",
  "execution_id": "exec_01",
  "runtime_status": "succeeded",
  "attempt_count": 2,
  "result": {},
  "error_class": null,
  "occurred_at": "2026-08-29T12:00:00Z"
}
```

규칙:

- callback delivery는 재시도하고 stable `callback_id`를 사용한다.
- callback은 runtime fact이며 업무 변경 명령가 아니다.
- Conductor는 callback 뒤 다음 Task를 생성하거나 실행하지 않는다.
- 실행 성공은 업무 완료 판정이 아니며, 커넥터의 변경 요청과 콜백 전달은 별개의 부수 효과다.

## Polling과 Webhook Ingress

Credential과 provider cursor가 필요한 외부 수신은 Conductor connections가 수행할 수 있다.

```text
connection scheduler
→ connector read 또는 webhook receive
→ raw item/ref와 cursor 내구성 반영
→ normalized ingress event
→ 호출자에게 전달
```

첫 사례로 메일을 5분마다 읽는 방안을 검토했다. 누락을 막기 위해 원본이나 참조를 내구성 있게 저장한 뒤 커서를 전진시킨다.
어떤 업무를 시작할지는 수신 단계에서 결정하지 않는다.

## 저장소

당시 저장소 스키마 구상:

```text
execution_requests
executions
attempts
leases
retry_timers
handler_manifests
connector_manifests
connections
polling_cursors
webhook_subscriptions
ingress_items
ingress_deliveries
callback_deliveries
idempotency_claims
```

다음은 저장하지 않는다.

```text
workflow definitions/versions
workflow instances
workflow Task graph
business records
workflow submissions
```

Execution input에는 필요한 bounded snapshot과 안정적인 reference만 저장한다. 최신 업무 데이터가 필요하면 business connector로 조회한다.

## 보안

- credential은 로그, callback, workflow input/output에 포함하지 않는다.
- handler manifest는 secret field와 redaction policy를 선언한다.
- connection 조회와 실행에서 workspace/owner scope를 검사한다.
- local handler도 connector와 같은 trust boundary 검증을 받는다.
- 임의 소스 실행은 허용하지 않고, 신뢰할 수 없는 코드는 별도 격리 없이는 실행하지 않는다.

## 관측성

모든 로그와 trace가 공유할 식별자:

```text
execution_request_id
execution_id
attempt_id
handler_key + version
connector_key + operation_key
workspace_id
workflow_instance_id + task_id
correlation_id + causation_id
```

민감 payload 전체를 기본 로그에 남기지 않고 redacted summary와 별도 result reference를 사용한다.

## 범위와 전환 원칙

업무 그래프 실행기와 동적 플러그인 로딩은 범위에서 제외했다.

단일 실행 파일에 커넥터를 내장하면 코드를 바꿀 때 호스트도 다시 배포해야 하지만, 배포와 롤백 단위는 하나다.
동적 플러그인은 독립 배포가 가능한 대신 호스트와 플러그인의 버전 조합을 검증하고 각 배포본의 롤백을 관리해야 한다.
또한 같은 프로세스에 로딩하는 것만으로는 장애나 권한이 격리되지 않는다. 강한 격리가 필요하면 별도 프로세스나
샌드박스를 운영해야 하므로, 이 설계에서는 독립 배포의 이점보다 격리와 버전 관리에 드는 비용이 크다.

이름 변경 시 이전 접두사에 별칭을 추가하는 대신
기존 실행을 마친 뒤 제출 형식과 커넥터 버전을 함께 전환하는 안이었다. 입력 스키마나 고정된 작업이 달라지면
기존 버전을 덮어쓰지 않고 새 버전을 등록한다.
