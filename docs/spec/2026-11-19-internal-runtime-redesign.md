# Conductor 실행 런타임 재설계 — 2026-11-19 제안

## v0.13.0 현행 계약과 읽는 법

이 문서는 [8월 서비스 설계](./2026-08-29-conductor-service-design.md)와 [9월 WASM 배포안](./2026-09-04-wasm-function-deployment.md)을 바탕으로 작성한 제안서다.
**아래 11월 제안의 인증 설정, 경로, 상태 코드, 수치, SQL은 v0.13.0 운영 지침이 아니다.**
특히 당시의 `v1`·`v2`는 전환 모델을 가리키며 릴리스 번호나 WASM ABI 버전과 구별한다.

| 구분 | v0.13.0에서 따를 계약 |
| --- | --- |
| 수신 인증 | 일반 HTTP 서버는 실행·등록·워커 요청을 자체 인증·인가하지 않는다. 등록과 워커 경로를 포함해 인증·인가하는 TLS 게이트웨이 뒤에 두고 직접 접근을 차단한다. `X-Workspace-Id`는 설정에 따라 필수이며, 보내면 경로와 일치해야 한다. [설정과 보안](../../README.md#quick-start) |
| 실행 | [실행 예제](../../README.md#run-and-read-an-execution)는 `handler`, `handler_version`, `operation`을 사용한다. [디코더](../../internal/executions/executions.go)는 `handler_key`, `operation_key`도 받는다. 비동기는 `Prefer: respond-async`와 워커가 필요하다. |
| 등록과 이벤트 | 워크스페이스별 `handlers`, `functions`, `events`를 사용한다. 11월 제안과 달리 [등록 가능한 종류](../../cmd/conductor/http_handlers.go)에는 `starlark`, `wasm` 외에 `djs`도 있다. 이벤트마다 `data._execution.workspace_id`와 `execution_request_id`가 필요하다. 외부 워커의 짧은 경로도 유지된다. [API 목록](../../README.md#general-http-api) |
| 자격증명과 실행 권한 | `credential_ref`와 함께 제출한 Bearer는 설정된 토큰 교환의 입력이지 서버 로그인 수단이 아니다. [시도별 위임 인가](../delegated-check.md)는 별도의 전용 모드이며 커넥터 토큰 교환과 혼용하지 않는다. [서비스 계정 예약 실행](../service-execution.md)은 별도 mTLS 리스너를 사용한다. |
| 저장소와 검증 | [저장소 및 마이그레이션](../../README.md#storage-and-recovery)과 [개발 검증](../../README.md#background-and-development)을 따른다. 제안서의 스키마를 직접 적용하지 않는다. |

## 11월 제안: 문제와 설계 결정

1.  **인증·권한 모델 부재**: 단일 전역 정적 토큰(`CONDUCTOR_SERVICE_TOKEN`)만으로 인증하며, 모든 핸들러·실행·커넥터가 워크스페이스 격리 없이 전역 네임스페이스를 공유한다.
2.  **자체 자격증명 보관 및 원문 토큰 노출**: `internal/connections`가 암호화된 자격증명을 직접 저장하고, `connector.credentials.invoke` `v2`/`v3`(`internal/connectors/credential_provider.go`)가 `X-Conductor-Human-Authorization` 원문 인간 토큰을 요구하여 비동기 큐 실행이 불가능하다(`v1`은 로컬 `TokenFile` 경로 기반).
3.  **미구현 우선순위/TTL 스케줄링 및 인라인 2단계 쓰기**: `ClaimNext`가 FIFO(`created_at, id`)만 지원하며 `deadline_at`은 실행 시점에만 확인한다. 또한 기존 동기 실행(`SubmitAndExecute`)은 실행 레코드 삽입과 인라인 리스 획득(`AcquireInlineLease` / `AcquireLease`)을 두 번의 별도 저장소 쓰기로 분리하여 중간 크래시 시 고아 실행이 남거나 2배의 Raft 지연이 발생한다.
4. **실행 언어와 이식성**: 전용 바이트코드 VM의 유지 비용이 컸다. WASM v1은 임포트를 금지해 커넥터를 호출할 수 없고 아티팩트 게시와 등록도 분리돼 있었다.
5. **고정 카탈로그**: 빌드 시점에 결정한 목록만으로는 테넌트마다 다른 API 주소와 새 커넥터를 수용하기 어려웠다.

### 목표와 제외 범위

워크스페이스별로 상태를 분리하고, 요청 원문 토큰 대신 송신자에 묶인 위임 토큰을 사용하는 방안을 제안했다.
[RFC 8693](https://datatracker.ietf.org/doc/html/rfc8693)은 토큰 교환, [RFC 9449](https://datatracker.ietf.org/doc/html/rfc9449)는 DPoP 증명,
[RFC 8707](https://datatracker.ietf.org/doc/html/rfc8707)은 대상 리소스 지정에 사용한다.
아래 경로·스코프·응답 형식은 이 표준 자체가 아니라 당시 연동 규약이다.

Conductor는 사용자·역할 관리, OAuth 인가 서버, 워크플로 그래프 실행기나 범용 네트워크 프록시가 아니다.
게스트는 등록된 커넥터만 사용하며 WASM 컴파일과 패키지 다운로드를 게스트에 맡기지 않는다.

### 실행 흐름과 신뢰 경계

```text
호출자 → 인증·인가 경계 → Conductor → 실행 저장소 → 콜백 대상
외부 워커 ↔ 리스 API          │
                            ├─ 토큰 교환·자격증명 전달 API
                            ├─ OCI 레지스트리
                            └─ 로컬 런타임 → 호스트 프록시 → 허용된 대상 API
```

1. **동기 Starlark**: 제출자의 토큰을 교환하고 원문은 폐기한다. 위임 토큰은 메모리에만 두고 요청 생성과 인라인 리스 획득을 한 트랜잭션으로 묶는다. 게스트의 `connector.call`은 호스트가 대신 실행하며 비밀은 반환하지 않는다.
2. **비동기 WASM**: 업로드 검증 후 OCI 다이제스트 참조만 등록한다. 제출 시 DPoP에 묶인 위임 토큰을 저장하고 202로 응답한다. 워커가 우선순위와 생성 시각으로 작업을 선택하고, 완료 후 콜백을 지수 백오프로 재전송한다.
3. **만료와 재전송**: 기본 마감은 5분으로 제안했다. 만료된 대기 작업은 `deadline_exceeded`로 실패 처리한다. 같은 요청이면 교환 없이 기존 상태를 반환하고 참조·우선순위·명시한 마감이 바뀌면 충돌로 처리한다.

### 제안한 구성 요소

*   `submission_claims` / `terminal_claims`: `submission_claims(workspace_id, execution_request_id)`는 제출 멱등성 원자 잠금 테이블이고, `terminal_claims(execution_id)`는 실행 단위 1회성 완료 보장을 위한 원자 잠금 테이블이다.
*   `payload.echo@1`: 입력 JSON을 그대로 출력으로 되돌려 헬스체크·스모크 테스트에 사용하는 시스템 내장(`workspace_id = ""`) 순수 핸들러.
*   `connector.invoke@2`: 카탈로그와 워크스페이스 커넥터를 호출하는 내장 핸들러다. `business`는 별도 인증된 호출만 허용하고 게스트 경로에서는 차단하는 안이었다.
*   `expected_connector_digest`: `api_key` 커넥터에 대해 canonical JSON(`version`, `purpose`, `id`, `header`, `prefix`, `operations`)으로 계산한 **43자 unpadded `base64.RawURLEncoding` SHA-256 다이제스트**다. Conductor는 `"api_key"` 커스텀 커넥터 등록 시 이를 필수로 요구하고(`"oauth2"` 커스텀 커넥터에서는 `expected_connector_digest` 및 `api_key_opts` 등록을 금지), 호출 시 `/credential` 응답(`DeliveredCredential`)의 `connector_digest`, `header`(대소문자 무시), `prefix`(`"" | "Bearer " | "Token "`, 공백 보존 정확 일치)와 대조한다.

## 11월 제안의 세부 계약

### A. 경로와 워크스페이스 격리

당시에는 워커 전용 Bearer와 일반 요청용 공유 비밀 또는 mTLS를 분리하고 인증 실패 시 요청을 거부하는 방안을 검토했다.
워크스페이스·액터 헤더를 필수로 하고, 별도로 인증된 이벤트 전달자만 이벤트별 액터를 지정할 수 있게 하려 했다.
외부에서 임의로 보낸 호출자 구분 헤더는 신뢰하지 않는다. **이 인증 미들웨어는 v0.13.0 일반 서버에 없다.**

*   제안한 모든 오류 응답은 통일된 JSON 포맷 `{"error": "...", "error_class": "..."}`를 사용한다.
*   **식별자·헤더·경로 검증 및 워크스페이스 격리**:
    *   경로의 `{workspace_id}`가 `"_legacy_v1"`(구 `v1` 격리 예약 식별자)이면 즉시 `403` `forbidden_workspace`를 반환하고, 그 외에는 `^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`로 검증한다(`400`).
    *   `X-Workspace-Id` 헤더는 필수이며 경로 `{workspace_id}`와 일치해야 한다(누락 `400`, 불일치 `403` `workspace_mismatch`).

다음 표는 당시 API 초안이다. `{ws}`는 워크스페이스 식별자다.

| Method & Path | Purpose & Payload Contract | Auth / Status Codes |
| --- | --- | --- |
| `POST /v1/workspaces/{ws}/executions` | 단건 실행(`handler_key`, `handler_version`, `execution_request_id`, `idempotency_key` [선택], `input` ≤ `64 KiB`, `subject_ref` ≤ `16 KiB`, `input_ref` ≤ `16 KiB`, `workflow_key`/`workflow_version`/`workflow_instance_id`/`task_id`/`node_key`/`correlation_id`/`causation_id`, `credential_ref`, `priority` `[-100,100]`, `deadline_at`, `timeout_seconds` [시도당 타임아웃; 동기 ≤ `105s`, 비동기 ≤ `86400s`], `callback_url`). `Prefer: respond-async` 지원. | `200`/`202`; `400`, `401`, `403`, `404`, `409`, `503` |
| `POST /v1/workspaces/{ws}/events` | 비동기 아웃박스 릴레이 이벤트 배치(`events[]` ≤ `25`건, 합계 ≤ `64 KiB`; `credential_ref == ""` 전용 — 아웃박스 DB에 원문 `subject_token` 보관 금지). | `202 Accepted`; `400`, `401`, `403`, `404`, `409`, `503` |
| `GET /v1/workspaces/{ws}/executions/{id}` | 실행 상태 조회 (`executions.workspace_id = ws` 조건; 타 워크스페이스 `404`). | `200`; `400`, `401`, `403`, `404` |
| `POST /v1/workspaces/{ws}/executions/{id}/cancel` | 실행 취소 (`executions.workspace_id = ws` 조건). | `200`; `400`, `401`, `403`, `404`, `409` |
| `GET /v1/workspaces/{ws}/executions/{id}/events` | 실행 감사/상태 이벤트 조회 (`executions.workspace_id = ws`, `?limit=<=100&offset=`, 기본 `100`, JSON 배열 응답). | `200`; `400`, `401`, `403`, `404` |
| `GET /v1/workspaces/{ws}/handlers` | 내장(`kind: "builtin"`, `runtime_abi: ""`) + 워크스페이스 Starlark(`"starlark"`, `"starlark/v1"`)/WASM(`"wasm"`, `"conductor:function/v1 또는 conductor:function/v2"`) 핸들러 목록 (`?limit=<=100&offset=`, 기본 `50`, JSON 배열 `{kind, manifest, runtime_abi, created_at}` 응답). | `200`; `400`, `401`, `403` |
| `POST /v1/workspaces/{ws}/handlers` | Starlark(`manifest`, `source`, `max_steps`, `allowed_modules`, `allow_connector`) 또는 WASM OCI 참조(`"kind": "wasm"`, `manifest`, `abi`, `artifact` [다이제스트 고정 OCI 참조]) 등록. `"kind": "wasm"`도 등록 시 OCI 풀 + `ValidateAndCompile` 검증 수행. 응답 `{kind, manifest, runtime_abi, artifact, created_at}`. | `201 Created`; `400`, `401`, `403`, `409` (`handler_exists` / `limit_exceeded` / `reserved_handler_key`), `502` |
| `POST /v1/workspaces/{ws}/handlers/wasm` | `multipart/form-data` (`manifest`, `abi`, `wasm` ≤ `4 MiB`; 전체 ≤ `5 MiB`) 업로드·검증·OCI 푸시·등록. 응답 `{kind: "wasm", manifest, runtime_abi, artifact, created_at}`. | `201 Created`; `400`, `401`, `403`, `409`, `502` (OCI 오류), `503` (`wasm_push_not_configured`) |
| `DELETE /v1/workspaces/{ws}/handlers/{key}/{version}` | 핸들러 소프트 삭제 (`deleted = 1` 툼스톤, 내장 핸들러 삭제 불가). | `204 No Content`; `400`, `401`, `403`, `404`, `409` |
| `GET /v1/workspaces/{ws}/connectors` | 워크스페이스 커스텀 커넥터 목록 (`?limit=<=100&offset=`, 기본 `50`, JSON 배열 `CustomConnectorRecord` 응답). | `200`; `400`, `401`, `403` |
| `POST /v1/workspaces/{ws}/connectors` | 커스텀 `ProviderInfo` 등록 (`provider_key`, `display_name`, `base_url`, `auth_type`, `expected_connector_digest`, `api_key_opts: {"header", "prefix"}`, `goauthy_provider_id`). 응답 `CustomConnectorRecord`. | `201 Created`; `400`, `401`, `403` (`forbidden_host`), `409` |
| `DELETE /v1/workspaces/{ws}/connectors/{provider_key}` | 커스텀 커넥터 삭제 (`deleted = 1`). | `204 No Content`; `400`, `401`, `403`, `404` |
| `GET /v1/connectors` & `GET /v1/connectors/{name}` | 글로벌 카탈로그 메타데이터 조회 (인증된 호출자용 읽기 전용). | `200`; `401`, `403`, `404` |
| `POST /v1/worker/tasks:poll`, `:heartbeat`, `:complete`, `:fail` | 외부 워커 폴링(`external_claimable = 1` 전용), 리스 연장(`lease_id`, `fencing_token`), 완료(`output` ≤ `64 KiB`), 실패(`error_class`, `error_message`, `retryable`). | 워커 전용 인증; `200`, `401`, `403`, `404`, `409` |

*   **`Manifest` 공통 스키마 (`manifest_json` ≤ `32 KiB`)**:
    *   기존 `handlers.Manifest` JSON 태그(`"handler_key"`, `"version"`, `"idempotency"` [`"pure"` | `"idempotent"` | `"side_effecting"`], `"default_timeout_seconds"`)를 유지하며 `"description"` 및 `"max_input_bytes"`(≤ `64 KiB`)를 추가한다. `timeout_seconds` 미지정 시 `default_timeout_seconds`(기본 `30s`)를 사용하며 전체 실행 수명은 `deadline_at`이 제한한다. 예약 키 `"payload.echo"` 및 `"connector.invoke"`는 모든 버전에서 워크스페이스 등록 `409 reserved_handler_key`로 차단한다.
*   **`POST /v1/workspaces/{workspace_id}/events` 아웃박스 배치 규칙**:
    *   업스트림 아웃박스 릴레이(`outbox-relay`)가 전달하는 `credential_ref == ""` 배치(`len(events) <= 25`, 페이로드 합계 `<= 64 KiB` 및 직렬화된 저장 요청 바이트 상한 `< 200,000 bytes` 사전 검사)를 처리한다(`credential_ref != ""` 포함 시 `400 validation_failed` 거부). 각 이벤트는 `id`, `name`(`conductor.execution.requested`, 그 외 이름은 `400`), `data._execution` 객체(`handler_key`, `handler_version`, `execution_request_id`, `idempotency_key`, `priority`, `deadline_at`, `timeout_seconds`, `callback_url`, `actor`, `subject_ref`, `input_ref`, `input`)를 포함한다.
    *   DB 커밋 이전에 전체 배치의 직렬화 크기·핸들러 존재 여부·`requested_deadline_at > now`·`idempotency_key` 충돌을 사전 검증(`PrecheckBatch`)한 뒤 단일 `Mutate`로 원자 커밋한다(동일 `execution_request_id` 재시도 배치는 멱등하게 기존 상태를 반환하며, 동시 `idempotency_key` `UNIQUE` 경합 시 `GetExecutionRequestByKey` 재조회 후 동일 요청이면 기존 상태 반환, 상이하면 `409 idempotency_conflict` 반환).
*   **직접 저장소 조회 및 컴파일 캐시**:
    *   워크스페이스 핸들러/커넥터는 `ResolveScoped(ctx, workspaceID, key, version)`로 저장소를 선형화 조회한다.
    *   WASM은 컴파일 결과를 재사용하고, Starlark 프로그램은 `(handler_key, version, source_hash)` 키 기반 크기 제한 맵(bounded map, 최대 256개)으로 캐시한다.

### B. 토큰 교환과 자격증명 갱신

발급자, 대상 리소스, 클라이언트 인증 정보와 ES256 DPoP 키를 별도로 지정한다.
증명의 `htu`는 HTTPS 발급자 기준 주소와 요청 경로로 구성한다. 실제 전송 주소와 검증 대상 주소를 구분하기 위해서다.

*   **토큰 교환 및 제출 순서 (`Submit` / `SubmitAndExecute`)**:
    1.  *원문 토큰 유출 차단*: `credential_ref != ""`인데 `Authorization: Bearer <token>`이 없으면 `401 unauthorized`를 반환한다. `Bearer <token>` 존재 시 `Input`, `SubjectRef`, `InputRef` JSON 문자열 값에 `<token>`(또는 SHA-256 지문 / `Bearer <token>`)이 포함되면 `400 validation_failed`로 거부한다.
    2.  *사전 멱등성 조회 (`checkIdempotency`)*: `GetExecutionRequestByKey(workspace_id, execution_request_id)` 및 `idempotency_key` 조회. 기존 요청이 존재하면 정규 요청 해시 일치를 확인한 뒤 기록된 상태를 즉시 반환하고 `/oidc/token`을 호출하지 않는다.
    3.  *핸들러·예산·마감 검증*: 핸들러 존재 여부와 재시도 예산(`normalizeRetryBudget` — G절 참조)을 확인하고(미등록 `404 handler_not_found`, 저장소 오류 `503`), `requested_deadline_at <= now`이면 `/oidc/token` 호출 없이 `400 validation_failed`를 반환한다.
    4.  *위임 토큰 교환*: `credential_ref != ""`이면 토큰 교환 API 호출:
        *   `POST /oidc/token` (`client_secret_basic`, form: `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`, `subject_token`, `subject_token_type=urn:ietf:params:oauth:token-type:access_token`, `requested_token_type=urn:ietf:params:oauth:token-type:access_token`, `scope=goauthy.connections.use`, `resource=<CONDUCTOR_GOAUTHY_RESOURCE>`), `DPoP` 증명(`htm=POST`, `htu=<CONDUCTOR_GOAUTHY_ISSUER>/oidc/token`, `jti`, `iat`; `ath` 미포함).
        *   `400 use_dpop_nonce` 수신 시 새 `jti` + `DPoP-Nonce`로 1회 즉시 재시도한다(2회째 실패 시 `goauthy_unavailable`).
        *   오류 매핑: `403 access_denied` / `400 invalid_grant` → `auth_expired`; `400 invalid_scope` / `unauthorized_client` / `invalid_target` / `invalid_dpop_proof` / `invalid_request` / `401 invalid_client` → `goauthy_misconfigured`; `503`/네트워크 오류 → `goauthy_unavailable`.
    5.  *`deadline_at` 유효값 계산 & 동시성 충돌 해소*: 요청자의 `requested_deadline_at`은 `execution_requests`에 보존하고, `effective_deadline_at = min(requested_deadline_at, delegationExpiresAt)`이 `<= now`이면 `401 auth_expired`를 반환한다. `submission_claims` / `UNIQUE` 쓰기 경합 패배 시 `checkIdempotency`를 재조회해 동일 요청이면 승리 레코드를 반환하고 상이하면 `409 idempotency_conflict`를 반환한다.
*   **호스트 프록시 자격증명 인출 및 갱신 오케스트레이션 (`CallProxy`)**:
    *   실행 중 게스트의 매 커넥터 호출(게스트 `connector.call` 기준 실행당 최대 **16회**, 초과 시 `proxy_limit_exceeded`로 즉시 중단)마다 `POST /auth/v1/connection-grants/{grant_id}/credential`을 호출한다(빈 본문, `Authorization: DPoP <delegation_token>`, `DPoP` 증명 `htm=POST`, `htu=<CONDUCTOR_GOAUTHY_ISSUER>/auth/v1/connection-grants/{grant_id}/credential`, `ath`, `jti`, `iat`).
    *   `404 Not Found` 시: 커넥터가 `"api_key"`로 확정된 경우 즉시 `auth_expired`로 종료하고, `"oauth2"`(또는 미확정)인 경우 `GET /auth/v1/connection-grants/{grant_id}/credential-status`(`htu=<ISSUER>/.../credential-status`)를 **1회** 프로브한다(`503`→`goauthy_unavailable`, `401` `WWW-Authenticate: DPoP error="invalid_dpop_proof"`→`goauthy_misconfigured`, 그 외 `400`/`401`→`auth_expired`):
        *   `state == "refreshing"` → `credential_refreshing`(`sideEffectDispatched == false`인 경우 `retry_wait` 스케줄러로 백오프 재시도 가능, 그 외 즉시 실패).
        *   `state == "ready"` → `POST .../credential`을 **1회** 재시도한다. 다시 `404`이면 상태 응답의 `allow_refresh`에 따라 처리한다.
            *   `allow_refresh=false`: `/refresh`를 호출하지 않고 즉시 `auth_expired`로 종료한다.
            *   `allow_refresh=true`: `POST /auth/v1/connection-grants/{grant_id}/refresh`(DPoP, `{"credential_version": status.Version}`)를 **1회** 호출한다. `200 OK` 시 `/credential`을 **1회** 재시도(재차 `404` 시 `auth_expired`), `409` 시 `credential_refreshing`, `503` 시 `goauthy_unavailable`, `401` `error="invalid_dpop_proof"` 시 `goauthy_misconfigured`, `404`/`502`/`400`/`401`/`uncertain` 시 `auth_expired`로 종결한다.
        *   `state == "uncertain"` / `"revoked"` / `404` → `auth_expired`.
    *   그 외 `/credential` 오류 매핑: `409` → `credential_conflict`; `503`/네트워크 → `goauthy_unavailable`; `401` `WWW-Authenticate: DPoP error="invalid_dpop_proof"` → `goauthy_misconfigured`; 그 외 `401`/`400` → `auth_expired`.
    *   **만료·바인딩 검증 (`DeliveredCredential` 응답)**: `kind == "oauth2"`일 때만 `now >= min(token_expires_at_unix_ms, consent_expires_at_unix_ms)`를 검사하고(만료 시 `auth_expired`), `kind == "api_key"`는 `now >= consent_expires_at_unix_ms`만 검사한다. `DeliveredCredential`(`kind`, `provider_id`, `connector_digest`, `header`, `prefix`, `token_expires_at_unix_ms`, `consent_expires_at_unix_ms`)의 `ProviderID`(커스텀 커넥터는 `goauthy_provider_id`), `Kind` vs `AuthType`, 및 커스텀 `"api_key"` 커넥터의 `connector_digest`(43자 `base64.RawURLEncoding`), `header`, `prefix` 불일치 시 `auth_mismatch`로 즉시 중단한다. `RedactSecrets`로 비밀 노출을 차단한다(게스트에 반환되는 업스트림 SaaS 응답 본문 포함).

### C. 큐 우선순위, 리스 선점 방지, 멱등성 및 저장소 `< 200,000 bytes` 쓰기 예산

*   **대리 PK(`execution_requests.id`) & 멱등성**:
    *   `execution_request_id`는 요청 불변 식별자이고 `idempotency_key`는 선택적 중복 방지 키(`""` 제외 고유 인덱스)다. 동일 `idempotency_key`로 상이한 `execution_request_id` 또는 정규 요청 해시(`handler_key`, `handler_version`, `input`, `subject_ref`, `input_ref`, `timeout_seconds`, `callback_url`, `priority`, `deadline_at`, `credential_ref`) 불일치 제출 시 `409 idempotency_conflict`를 반환한다. `workspace_id != ""`인 요청의 PK는 `storage.ScopedRequestID` = `"req_" + sha256_hex(workspace_id + "\x00" + execution_request_id)[:32]`(128-bit), `storage.ScopedExecutionID` = `"exec_" + sha256_hex(workspace_id + "\x00" + execution_request_id)[:32]`를 사용한다.
    *   `UNIQUE(workspace_id, execution_request_id)`와 `submission_claims(workspace_id, execution_request_id)`로 유일성을 보장한다. 모든 조회·콜백·이벤트·클레임 쿼리는 `JOIN execution_requests r`로 원문 `r.execution_request_id`와 `r.input`을 프로젝션한다.
    *   `deadline_at` 미지정 시 `requested_deadline_at = now + 5m`, `deadline_explicit = 0`을 저장하며, `checkIdempotency`는 `DeadlineExplicit == 1`일 때 저장된 `requested_deadline_at`과 비교한다.
    *   `metadata` 문자열(`execution_request_id`, `workflow_key`, `workflow_instance_id`, `task_id`, `node_key`, `correlation_id`, `causation_id`, `idempotency_key`)은 각 `<= 256 B`, `error_message`는 `<= 1 KiB`로 제한한다.
*   **단일 트랜잭션 리스, 만료 처리 및 폴링**:
    *   동기 실행은 `CreateAndLeaseInlineExecution`으로 요청·실행·`active` 리스(`worker_id = "inline:" + workerID`, 인라인 리스 TTL `max(timeout_seconds + 30s, 60s)` 최대 `135s`, 실행 중 `15s` 백그라운드 하트비트 유지)·`execution.requested` + `execution.started` 이벤트를 단일 저장소 `Mutate`로 생성한다.
    *   내부 비동기 워커 리스 TTL은 `60s`(백그라운드 하트비트 `15s` < `TTL/3`)로 유지한다. 실행 상태(`executions.status`)는 `queued`, `running`, `retry_wait`, `succeeded`, `failed`, `cancelled`를 사용하며(기존 `"timed_out"` 제거), 타임아웃 만료는 `status='failed', error_class='deadline_exceeded'`, 미확정 리스 만료는 `status='failed', error_class='outcome_unknown'`으로 기록한다.
    *   `ClaimNextForScope(ctx, workerID, ttl, scopeFilter, externalOnly)`는 `WHERE e.status IN ('queued','retry_wait') AND r.effective_deadline_at > ? AND (e.status='queued' OR EXISTS(SELECT 1 FROM retry_timers t WHERE t.execution_id=e.id AND t.status='scheduled' AND t.run_at<=?))` 조건으로 `priority DESC, created_at ASC, id ASC LIMIT 1`을 클레임하며, `attempt_number = COALESCE(MAX(attempts.attempt_number), 0) + 1`로 `(ExecutionRequestRecord, LeaseRecord, error)`를 반환한다(`externalOnly=true` → `external_claimable = 1`; `externalOnly=false && scopeFilter=true` → `external_claimable = 0`; `scopeFilter=false` → 필터 미적용).
    *   실행 실패 시 무조건 `ReleaseLease`를 호출하지 않으며(`finishLease`가 터미널/재시도 전이를 원자 처리), `RecoverExpiredExecutions`는 `1s ± 20%` 지터 주기로 `status IN ('queued','retry_wait') AND effective_deadline_at <= now` 작업을 `failed`(`deadline_exceeded`)으로 전이한다(`claim_id = "recover-expired:" + id`, 현재 `attempt_number` 기록, `terminal_claims`, `attempts`, `callbacks`, `execution_events`, `delegation_token = x''` 포함). `RecoverExpiredLeasesBatch`는 `inline:%` 리스·미저장 토큰 리스(`r.credential_ref <> '' AND length(r.delegation_token) = 0`)·`MaxAttempts == 1` `"side_effecting"` 리스·최종 시도 소진(`l.attempt_number >= r.max_attempts`) 리스 만료 시 `failed`(`outcome_unknown`)로 종결하고, `MaxAttempts > 1 AND l.attempt_number < r.max_attempts` 만료 리스는 `r.effective_deadline_at <= now`이면 `failed`(`deadline_exceeded`), `r.effective_deadline_at > now`이면 `status='retry_wait'` 전이와 함께 `retry_timers(execution_id, attempt_number, run_at=now, status='scheduled')` 행을 upsert한다. 활성 리스가 없는 고아 `'running'` 행은 `claim_id = "recover-orphan:" + id`로 만료 시 `deadline_exceeded` 아니면 `outcome_unknown`으로 종결한다. 터미널 종결 시 `delegation_token = x''`로 스크러빙한다.
*   **저장소 `< 200,000 bytes` (Raft 명령 크기 상한) 단일 저장 예산**:
    *   `CreateExecution` 시 `input`(≤ `64 KiB`) + `subject_ref`(≤ `16 KiB`) + `input_ref`(≤ `16 KiB`) + `delegation_token`(≤ `8 KiB`) = 원문 최대 `104 KiB`(base64 합계 `~138.7 KiB < 200,000 bytes`)를 `execution_requests`에만 1회 저장한다(`executions.input` 중복 제거).
    *   `CompleteExecutionWithLease`(`:complete`) 시 `executions.output`(≤ `64 KiB`, base64 `~85.3 KiB`)에만 출력을 1회 저장하고, `callbacks.payload`에는 출력이 제외된 메타데이터 JSON만 저장한다(`callback_deliveries`는 `payload` 컬럼 없이 `JOIN callbacks`로 `c.payload` 조회).

### D. 런타임 커스텀 커넥터 & SSRF 방어

*   **스키마 & 등록 (`POST /v1/workspaces/{ws}/connectors`)**:
    *   `custom_connectors` 테이블(`PRIMARY KEY (workspace_id, provider_key)`, 활성 커넥터 워크스페이스당 최대 **256개**, 초과 시 `409 limit_exceeded`)에 `provider_key`, `display_name`, `base_url`(`https://` 필수, 경로·쿼리·userinfo·IP 리터럴 금지), `auth_type`(`"oauth2"` | `"api_key"`), `goauthy_provider_id`, `expected_connector_digest`(43자 base64url; `"api_key"` 필수, `"oauth2"` 금지), `api_key_opts_json`(`header` ∈ `{"Authorization","X-API-Key"}`, `prefix` ∈ `{"","Bearer ","Token "}`; `"api_key"` 필수, `"oauth2"` 금지), `deleted`를 저장한다.
    *   전역 카탈로그 및 내장 키와 충돌하는 `provider_key`는 거부한다. 외부 자격증명의 제공자 식별자는 별도로 매핑한다.
    *   `base_url` 호스트가 `CONDUCTOR_ALLOWED_CUSTOM_CONNECTOR_HOSTS`(콤마 구분 정확 호스트명 또는 `*.suffix` 와일드카드, HTTPS 포트 443 전용; 미설정 시 `403 forbidden_host`)와 일치할 때만 등록한다.
*   **실행 라우팅 & SSRF 방어 (`240 KiB` 상한)**:
    *   내장 프로바이더에 테넌트 변수(`vars`, 예: 계정별 서브도메인)가 필요한 경우 `callInput.vars`를 `Catalog.Info(name, vars...)`에 전달해 `BaseURL`을 해석한 뒤 `CONDUCTOR_ALLOWED_CUSTOM_CONNECTOR_HOSTS`로 호스트를 검증하고, 커스텀 커넥터는 `common.NewOAuthHTTPClient` / 기존 `rawRequest`(`internal/connectors/operations.go`)로 `"raw"`/`"http"` 호출만 허용한다(`Host` 및 hop-by-hop 헤더 차단).
    *   카탈로그와 커스텀 커넥터에는 `SafeDialContext`(사설·특수 대역 차단, DNS 리바인딩 방어) + `deliveryHTTPClient` 기반 `TLS 1.2+` + `30s` 호출당 HTTP 타임아웃 + `CheckRedirect: http.ErrUseLastResponse`와 `3xx` 응답 시 `ErrSSRFBlocked`를 반환하는 래핑 `http.RoundTripper` + `limitReadCloser(240 KiB)` + `SetEscapeHTML(false)` 후 프록시 JSON `<= 255 KiB` 검사(`connector.invoke@2` 최종 출력 `<= 64 KiB`)를 적용한다.
    *   **콜백 URL SSRF 방어**: 요청별 `callback_url`은 제출 시 `https://` + `CONDUCTOR_ALLOWED_CALLBACK_HOSTS`를 동기 검증(`400`/`403`)하고 전달 시 `SafeDialContext` + `3xx` 차단 `RoundTripper`를 적용하며, 전역 `CONDUCTOR_CALLBACK_TOKEN`은 오직 `CONDUCTOR_CALLBACK_URL`에만 전송한다.

### E. Starlark 런타임 & 게스트 오류 계약

*   `POST /v1/workspaces/{ws}/handlers`(`manifest`, `source` ≤ `96 KiB` [저장소 base64 `128 KiB` + `manifest <= 32 KiB` < `200,000 bytes`], `max_steps` ∈ `[1, 10_000_000]` 기본 `1_000_000`, `allowed_modules` ⊂ `{json, math, time, base64, hex}`, `allow_connector` bool) 등록 시 파싱·`def run(input):` 시그니처(단일 위치 인자, varargs/kwargs 금지)·내장 키(`"payload.echo"`, `"connector.invoke"`) 충돌·활성 핸들러 상한(Starlark+WASM 합산 `256`개, `409 limit_exceeded`)을 검증한다.
*   실행 시 `thread.SetMaxExecutionSteps(maxSteps)`, Go `context` 타임아웃(`thread.Cancel`), 및 Conductor `json`/`base64`/`hex` 모듈 wrapper 디코딩·직렬화 상한(`<= 1 MiB`)을 적용한다. `connector.call(req_dict)`는 단일 `starlark.Dict` 인자(직렬화 `<= 64 KiB`, `vars` 필드 선택)를 받고, `time` 모듈은 읽기 전용 UTC `now()`/`parse_time`만 노출하며(`time.sleep` 제외), `base64`/`hex` 모듈은 `encode(str)->str`/`decode(str)->str`을 제공한다.
*   **호스트-게스트 오류 계약**:
    *   *치명적 호스트 오류*(`auth_expired`, `auth_mismatch`, `proxy_limit_exceeded`, `forbidden_provider`, `goauthy_unavailable`, `goauthy_misconfigured`, `credential_refreshing`, `credential_conflict`): 게스트에 JSON을 반환하지 않고 즉시 중단한다.
    *   *도메인/업스트림 프록시 오류*(`4xx`/`5xx`/`rate_limited`/`upstream_unauthorized`, `unsupported_operation`, `ssrf_blocked`, `response_too_large`, `invalid_input`): `{"error": {"class": "...", "message": "...", "retryable": bool}}` JSON을 게스트에 반환한다. 게스트가 최상위 `{"error": ...}`를 반환하거나 미처리 예외(`state.lastProxyError` 일치)로 종료할 때 허용된 도메인 오류 클래스(`upstream_unauthorized`, `rate_limited`, `not_found`, `conflict`, `validation_failed`, `connector_error`, `handler_error`)에 한해 `*handlers.Error`로 보존한다(호스트 인프라 재시도 트리거에는 사용 불가).

### F. WASM 직접 업로드 → OCI Push 및 비재진입 `conductor:function/v2` ABI

*   **`multipart/form-data` 업로드 (`POST /v1/workspaces/{ws}/handlers/wasm`)**:
    *   `MaxBytesReader = 5 MiB`, 타임아웃 `30s`, 파트 `manifest`(≤ `32 KiB`), `abi`(`"conductor:function/v1"` | `"conductor:function/v2"`), `wasm`(≤ `4 MiB`). 제안한 업로드 레지스트리(스킴 제외 `<host>[:port][/prefix]`) 미설정 시 `503 wasm_push_not_configured`. 기존 `CONDUCTOR_WASM_REGISTRY_{USERNAME,PASSWORD,TOKEN,PLAIN_HTTP}`와 `v1`/`v2` 미디어 타입(`application/vnd.conductor.function.v2`, `application/vnd.conductor.function.wasm.v2+wasm`)을 사용한다.
    *   충돌 검사(`409`) 및 `ValidateAndCompile`(`v1` 임포트 금지, `v2` `conductor.connector_call(i32,i32,i32,i32)->i64`만 허용, 공통 `alloc`/`invoke`/`dealloc`/`memory` ≤ 256페이지, `WithStartFunctions()`로 `_start` 자동 실행 비활성화) 통과 후에만 `<workspace_id>/<handler_key>:<version>-<blob_sha256_12>` 태그로 push하고 다이제스트 고정 참조 `@<manifest_digest>`를 저장소에 저장한다(DB 삽입 `409` 충돌 시 최선 노력으로 태그 정리).
*   **비재진입 `conductor:function/v2` ABI**:
    *   게스트가 사전 할당한 `[req_ptr, req_ptr+req_len)`(요청 JSON `{"provider","operation_key","object_name","record_id","path","method","query","body"}`) 및 `[resp_ptr, resp_ptr+resp_cap)`를 `uint64(uint32(...))`로 확장한 뒤, 외부 HTTP 호출 **이전**에 `mod.Memory().Size()` OOB 검사(위반 시 `mod.CloseWithExitCode(ctx, 1)`, 트랩 시 `dealloc` 미호출) 및 `req_len > 64 KiB` / `resp_cap < 256 KiB` 시 `-1` 반환을 수행한다.
    *   치명적 호스트 오류 시 `mod.CloseWithExitCode(ctx, 1)`로 게스트를 즉시 중단하고, 정상/도메인 오류 시 `{"output": ...}` 또는 `{"error": ...}` UTF-8 JSON(≤ `256 KiB`)을 `resp_ptr`에 쓰고 `int64(written_len)`(`0 <= written_len <= resp_cap`)을 반환한다. 게스트 `invoke`가 허용된 도메인 `{"error": ...}`를 반환하면 `*handlers.Error`로 승격한다.

### G. 실행 위치(`external_claimable`), `Manifest.Idempotency` 및 재시도 예산 규약

*   **실행 위치 분리**: `Starlark`, `WASM`, 내장 핸들러는 `external_claimable = 0`(내부 워커 전용), 미등록 외부 워커 핸들러는 `credential_ref == ""`일 때만 `external_claimable = 1`로 허용한다(`credential_ref != ""` 미등록 핸들러는 `404 handler_not_found`).
*   **`Manifest.Idempotency`, `MaxAttempts = 1` 및 부작용 발생 전 재시도 규약**:
    *   `allow_connector: true` Starlark 및 WASM `v2`는 기본 `"side_effecting"`(`"pure"` 금지), `"side_effecting"` 및 비-읽기 `connector.invoke@2`(읽기 판별: `operation_key` 끝 세그먼트가 `get`/`read`/`list`/`search`/`schema`이거나 `raw`/`http`에서 `method == "GET"`인 경우; `raw`/`http` 외 오퍼레이션에서 `input.Path`/`Method` 금지)는 `MaxAttempts = 1`로 고정한다(`connector.invoke@2` 내부 `Manifest.Idempotency` `"provider-defined"`는 `normalizeRetryBudget`에서 읽기/비-읽기 판별에 매핑).
    *   단, `sideEffectDispatched == false`(현재 시도에서 아직 외부 SaaS HTTP 요청이 1건도 발송되지 않은 상태)에서 발생한 `credential_refreshing`, `goauthy_unavailable`, `credential_conflict`는 외부 부작용이 없으므로 `MaxAttempts == 1` 제한을 우회해 비동기 큐 `retry_wait` 재시도를 허용한다(`attempt_number`는 증가시키되 `pre_side_effect_retries` / `retry_timers` 누적 횟수 `<= 12`회 및 첫 사전 부작용 대기 `<= 1m` 상한 내 `>= 5s` 백오프로 스케줄하며, 첫 외부 SaaS HTTP 발송 이후에는 즉시 실패 기록한다).

## 대안과 선택 근거

| 항목 | 채택안 | 기각안 및 사유 |
| --- | --- | --- |
| A. 동적 스크립트 | 제한된 문법의 Starlark | 전용 VM의 유지 비용과 범용 인터프리터의 가변 상태·비결정적 기능 노출을 피한다. |
| B. 인증 | 역할별 비밀 또는 mTLS와 검증된 헤더 | 단일 전역 토큰으로는 워크스페이스별 권한을 구분하기 어렵다. |
| C. 위임 | RFC 8693 + DPoP + RFC 8707과 명시적 갱신 | 액터 헤더와 `client_credentials`만으로 사용자를 대신하면 서비스 권한을 잘못 적용할 수 있다. |
| D. WASM 등록 | `POST .../handlers/wasm` 직접 업로드 + `POST .../handlers` OCI 참조 병행 | OCI 사전 푸시만 강제 시 개발자 워크플로 단절하므로 기각. |
| E. 커넥터 격리 | `Catalog.Info` + `custom_connectors` + `SafeDialContext` | 인프로세스 커넥터가 없는 외부 워커만 허용 시 저지연 Starlark/WASM 프록시 불가하므로 기각. |
| F. `v1 -> v2` 전환 | 다운타임 컷오버 + 신규 `v2` 스토어 초기화 | 무중단 혼합 버전 운영(`v1`/`v2` 비호환), 12테이블 인플레이스 `ALTER` 마이그레이션(복잡도·크래시 위험) 기각. |

## 위험과 완화 방안

1.  **인프로세스 Starlark/WASM 메모리 DoS**: `SetMaxExecutionSteps`만으로 거대 문자열/디코딩 OOM을 완전히 막을 수 없음 → 입력 `64 KiB`, Starlark 소스 `96 KiB` 및 반복/디코딩 `1 MiB` 상한, WASM 동시 컴파일(`GOMAXPROCS*2`)·인스턴스(`32`) 세마포어, `256`-핸들러/커넥터 상한, 게이트웨이 레이트 리밋으로 완화하며 비신뢰 코드는 외부 워커로 격리.
2.  **자격증명 만료 및 OAuth2 토큰 탈취 위험**: 비동기 큐 대기 후 OAuth2 자격증명 조회가 `404`이면 `credential-status`를 확인한다. 상태가 `ready`이면 `/credential`을 1회 재시도한다. 다시 `404`이면 `allow_refresh=false`일 때는 `/refresh` 호출 없이 `auth_expired`로 종료하고, `allow_refresh=true`일 때만 갱신을 1회 시도한다. 또한 `"oauth2"` 커스텀 커넥터가 `expected_connector_digest` 없이 `goauthy_provider_id`를 지정하므로 `CONDUCTOR_ALLOWED_CUSTOM_CONNECTOR_HOSTS`는 신뢰된 전용 SaaS 호스트로만 제한하고 `POST .../connectors`에 고권한 RBAC를 요구한다.
3. **DPoP 키 교체와 호출 비용**: 대기 중인 토큰의 바인딩을 유지하려고 `current`와 `previous` 두 키를 함께 읽는 안을 검토했다. 자격증명 요청 부하를 제한하려고 실행당 호출을 16회로 제한했다.
4.  **SSRF / 리다이렉트 / 콜백 토큰 유출**: DNS 리바인딩·`302` 리다이렉트·HTML 이스케이프 팽창·임의 `callback_url` → `SafeDialContext` + `3xx` 차단 `RoundTripper` + `limitReadCloser(240 KiB)` + `SetEscapeHTML(false)` 후 `255 KiB` 검사 + `callback_url` `CONDUCTOR_CALLBACK_TOKEN` 미부착으로 방어.
5.  **다중 파드 만료 스위퍼 경합**: 동시 다중 파드의 `RecoverExpiredExecutions` 호출 경합 → `1s ± 20%` 지터 및 `LIMIT 100` 상한으로 완화.

## 당시의 비기능 요구사항

*   **보안 및 격리**: `workspace_id` 기반 스키마 격리, `execution_requests` 원문 토큰 유출 거부, `RedactSecrets`로 원문 자격증명·위임 토큰·시크릿·게스트 응답 본문 노출 차단, `CONDUCTOR_ALLOWED_CUSTOM_CONNECTOR_HOSTS`/`CONDUCTOR_ALLOWED_CALLBACK_HOSTS` Fail-Closed, `X-Conductor-Service-Caller` 엣지 스트리핑 + 역할별 분리 시크릿/mTLS 인증.
*   **성능 및 타임아웃**: HTTP 서버 `ReadHeaderTimeout 10s`, `WriteTimeout 3m`(동기 `105s` + 교환 + Raft 커밋 여유 확보), `IdleTimeout 2m`, 그레이스풀 셧다운 `15s`; 동기 실행 `timeout_seconds <= 105s`, 비동기 `<= 86400s`, 기본 `deadline_at` `5m`.
*   **확장성 및 자원 상한**: 저장소 단일 `Mutate` `< 200,000 bytes`, `Input`/`Output` ≤ `64 KiB`, Starlark `source` ≤ `96 KiB`, `SubjectRef`/`InputRef` ≤ `16 KiB`, `DelegationToken` ≤ `8 KiB`, 메타데이터 문자열 각 `<= 256 B`, `error_message <= 1 KiB`; 워크스페이스당 활성 핸들러 `256`개(Starlark+WASM 합산)·활성 커스텀 커넥터 `256`개, 목록 조회 기본 `50`~`100` 상한; WASM 컴파일 세마포어 `runtime.GOMAXPROCS(0)*2`·동시 인스턴스 `32`개, 실행당 프록시 호출 `16`회, `/events` 배치 `25`건(`<= 64 KiB`) 상한.
*   **감사 및 관측성**: 모든 실행·프록시·생성·삭제 연산에 `log/slog` JSON 구조화 감사 로그(`event`, `execution_id`, `workspace_id`, `actor_type`, `actor_id`, `grant_id`, `error_class`)를 기록한다.

## 전환안과 구현 순서

당시에는 혼합 버전 쓰기를 피하려고 기존 실행 종료, 백업과 WASM 메타데이터 보존, 새 스키마로 일괄 전환,
실패 시 백업 복귀를 검토했다. 현행 데이터 디렉터리를 초기화하거나 아래 DDL을 실행하라는 의미가 아니다.

### 0단계: 연동 전제

토큰 교환 시 대상 리소스와 DPoP 바인딩을 확인하고, 자격증명 조회·상태 확인·갱신의 응답과 오류를 구분할 수 있어야 한다.

### 1단계: 워크스페이스 키와 큐 스키마 초안

*   **당시 변경 대상으로 본 파일**:
    *   `internal/storage/store.go` `(Modify)`
    *   `internal/storage/executions.go` `(Modify)`
    *   `internal/storage/callbacks.go` `(Modify)`
    *   `internal/storage/leases.go` `(Modify)`
    *   `internal/storage/handlers.go` `(Modify)`
    *   `internal/storage/connectors.go` `(Create)`
    *   `internal/storage/store_test.go` `(Modify)`
*   **구체 구현**:
    *   `internal/storage/store.go`: `schemaIdentity = "conductor-rhiza-v2"`(`conductor-rhiza-v1` 감지 시 오류 반환). 공통 테이블(`schema_metadata`, `attempts`, `callbacks`, `retry_timers`, `execution_events`, `terminal_claims`)은 유지하고, `v2` 신규/수정 테이블 DDL은 다음과 같다:
        ```sql
        CREATE TABLE IF NOT EXISTS execution_requests (
          id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL,
          execution_request_id TEXT NOT NULL,
          idempotency_key TEXT NOT NULL DEFAULT '',
          handler_key TEXT NOT NULL,
          handler_version TEXT NOT NULL,
          input BLOB NOT NULL,
          subject_ref TEXT NOT NULL DEFAULT '',
          input_ref TEXT NOT NULL DEFAULT '',
          workflow_key TEXT NOT NULL DEFAULT '',
          workflow_version TEXT NOT NULL DEFAULT '',
          workflow_instance_id TEXT NOT NULL DEFAULT '',
          task_id TEXT NOT NULL DEFAULT '',
          node_key TEXT NOT NULL DEFAULT '',
          correlation_id TEXT NOT NULL DEFAULT '',
          causation_id TEXT NOT NULL DEFAULT '',
          actor_type TEXT NOT NULL,
          actor_id TEXT NOT NULL,
          credential_ref TEXT NOT NULL DEFAULT '',
          delegation_token BLOB NOT NULL DEFAULT x'',
          delegation_expires_at TEXT NOT NULL DEFAULT '',
          priority INTEGER NOT NULL DEFAULT 0,
          requested_deadline_at TEXT NOT NULL,
          effective_deadline_at TEXT NOT NULL,
          deadline_explicit INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 1,
          external_claimable INTEGER NOT NULL DEFAULT 0,
          callback_url TEXT NOT NULL DEFAULT '',
          created_at TEXT NOT NULL,
          UNIQUE(workspace_id, execution_request_id)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_requests_idempotency
          ON execution_requests(workspace_id, idempotency_key) WHERE idempotency_key <> '';

        CREATE TABLE IF NOT EXISTS submission_claims (
          workspace_id TEXT NOT NULL,
          execution_request_id TEXT NOT NULL,
          execution_id TEXT NOT NULL,
          claimed_at TEXT NOT NULL,
          PRIMARY KEY (workspace_id, execution_request_id)
        );

        CREATE TABLE IF NOT EXISTS executions (
          id TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL,
          execution_request_id TEXT NOT NULL,
          handler_key TEXT NOT NULL,
          handler_version TEXT NOT NULL,
          status TEXT NOT NULL,
          attempt_count INTEGER NOT NULL DEFAULT 0,
          output BLOB,
          error_class TEXT NOT NULL DEFAULT '',
          error_message TEXT NOT NULL DEFAULT '',
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          completed_at TEXT NOT NULL DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS callback_deliveries (
          id TEXT PRIMARY KEY,
          callback_id TEXT NOT NULL,
          execution_id TEXT NOT NULL,
          target_url TEXT NOT NULL,
          status TEXT NOT NULL,
          attempt_count INTEGER NOT NULL DEFAULT 0,
          next_attempt_at TEXT NOT NULL,
          last_error TEXT NOT NULL DEFAULT '',
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS starlark_handlers (
          workspace_id TEXT NOT NULL,
          handler_key TEXT NOT NULL,
          version TEXT NOT NULL,
          manifest_json TEXT NOT NULL,
          source TEXT NOT NULL,
          max_steps INTEGER NOT NULL,
          allowed_modules_json TEXT NOT NULL,
          allow_connector INTEGER NOT NULL DEFAULT 0,
          deleted INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL,
          PRIMARY KEY (workspace_id, handler_key, version)
        );

        CREATE TABLE IF NOT EXISTS wasm_handlers (
          workspace_id TEXT NOT NULL DEFAULT '',
          handler_key TEXT NOT NULL,
          version TEXT NOT NULL,
          abi TEXT NOT NULL,
          artifact TEXT NOT NULL,
          manifest_json TEXT NOT NULL,
          deleted INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL,
          PRIMARY KEY (workspace_id, handler_key, version)
        );

        CREATE TABLE IF NOT EXISTS custom_connectors (
          workspace_id TEXT NOT NULL,
          provider_key TEXT NOT NULL,
          display_name TEXT NOT NULL,
          base_url TEXT NOT NULL,
          auth_type TEXT NOT NULL,
          goauthy_provider_id TEXT NOT NULL,
          expected_connector_digest TEXT NOT NULL DEFAULT '',
          api_key_opts_json TEXT NOT NULL DEFAULT '',
          deleted INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL,
          PRIMARY KEY (workspace_id, provider_key)
        );
        ```
        1~3단계 빌드 호환을 위해 `dynamic_handlers`·`dynamic_handler_bytecode`·`handler_manifests`·`connector_manifests`·`execution_request_credentials` 테이블/메서드 및 `ensure*Schema`는 4단계에서 제거할 때까지 유지한다.
    *   `internal/storage/executions.go` & `callbacks.go`: `ScopedRequestID(ws, reqID)`/`ScopedExecutionID(ws, reqID)`(128-bit) 헬퍼, `ErrLimitExceeded`, `ExecutionRequestRecord.ExecutionRequestID` / `ExecutionRecord.WorkspaceID`, `BatchCreateResult{ExecutionID, ExecutionRequestID, Status, Created}` 추가. `CreateExecution(ctx, r ExecutionRequestRecord, executionID string) (bool, error)`, `SaveExecutionBatch(ctx, reqs []ExecutionRequestRecord) ([]BatchCreateResult, error)`(내부에서 `ScopedExecutionID(r.WorkspaceID, r.ExecutionRequestID)` 생성 및 `idempotency_key` 경합 시 재조회), `CreateAndLeaseInlineExecution(ctx, req ExecutionRequestRecord, executionID, workerID string, leaseTTL time.Duration) (LeaseRecord, bool, error)`(`bool`은 `created`; `submission_claims` 경합 패배 시 `created=false` + `checkIdempotency` 처리), `GetExecutionRequestByKey(ctx, ws, reqID) (ExecutionRequestRecord, error)`, `ListExecutionEvents(ctx, ws, id string, limit, offset int) ([]ExecutionEventRecord, error)` 구현. `GetExecution`/`complete`(기존 `"timed_out"` 분기 제거 → `"failed"` 통일)/`CancelExecution`/`ExpireExecution`은 `JOIN execution_requests r`로 `r.execution_request_id`·`r.input` 프로젝션, `DueCallbackDeliveries`/`CallbackDelivery`는 `JOIN callbacks c`로 `blob(c.payload)` 읽기. 터미널 종결 시 `delegation_token = x''` 스크러빙.
    *   `internal/storage/leases.go`: `ClaimNextForScope(ctx, workerID, ttl, scopeFilter, externalOnly bool) (ExecutionRequestRecord, LeaseRecord, error)`(`retry_timers` 포함, `attempt_number = COALESCE(MAX(attempts.attempt_number), 0) + 1`), `RecoverExpiredExecutions(ctx, now time.Time, limit int) (int, error)`(`claim_id = "recover-expired:" + id`, 현재 `attempt_number`), `RecoverExpiredLeasesBatch(ctx, now time.Time, limit int) (int, error)`(`retry_timers` upsert 포함) 추가(기존 `ClaimNext`/`AcquireInlineLease` 3-인자 및 `RecoverExpiredLeases`/`RecoverExpiredInlineLeases` 2-인자 시그니처는 4단계까지 호환 유지).
    *   `internal/storage/handlers.go` & `connectors.go`: `SaveStarlarkHandler`, `GetStarlarkHandler(ctx, ws, key, ver)`, `ListStarlarkHandlers(ctx, ws, limit, offset)`, `DeleteStarlarkHandler(ctx, ws, key, ver)`, `SaveWASMHandlerScoped`, `GetWASMHandlerScoped(ctx, ws, key, ver)`, `ListWASMHandlersScoped(ctx, ws, limit, offset)`, `DeleteWASMHandlerScoped(ctx, ws, key, ver)`, `SaveCustomConnector`, `GetCustomConnector(ctx, ws, key)`, `ListCustomConnectors(ctx, ws, limit, offset)`, `DeleteCustomConnector(ctx, ws, key)` 구현(기존 `ListWASMHandlers`/`DeleteWASMHandler`/`ListDynamicHandlers`/`GetDynamicHandler`/`SaveHandlerManifest`/`SaveConnectorManifest`는 4단계까지 유지).
* **검증 목표**: 워크스페이스별 ID와 멱등성 인덱스, 고아 리스 복구, 재시도 분기, 등록 상한, 쓰기 예산과 콜백 조인.

### 2단계: 위임 클라이언트와 호스트 프록시

교환·자격증명 전달 클라이언트, 커스텀 커넥터, 안전한 연결과 콜백 처리를 함께 검토한다.
DPoP nonce 재시도, 만료·갱신 경합, API 키 바인딩 불일치, 사설 주소와 리다이렉트 차단, 응답 상한과 콜백 토큰 분리가 검증 대상이다.

### 3단계: 런타임과 실행 서비스

*   `internal/handlers/handlers.go`: `Manifest{..., Description, MaxInputBytes}`, `Request{..., CredentialRef string, DelegationToken string}` (`json:"-"`)`, `StarlarkSpec`, `WASMSpec`(기존 `wasm.go` 타입에 `WorkspaceID`, `Deleted`, `CreatedAt` 확장), `ScopedLoader` (`LoadStarlark(ctx, ws, key, ver) (StarlarkSpec, error)`, `LoadWASM(ctx, ws, key, ver) (WASMSpec, error)`), `ResolveScoped(ctx, r *Registry, loader ScopedLoader, wasmRT *WASMRuntime, proxy ProxyCaller, ociFetch WASMFetchFunc, ws, key, ver string) (Handler, error)`, `TokenExchanger` (`ExchangeToken(ctx, subjectToken string) ([]byte, time.Time, error)`), `ProxyCaller` (`ExecuteProxyCall(ctx, ws, credRef, delToken string, callInput json.RawMessage) (json.RawMessage, error)`) 정의.
*   `internal/handlers/starlark.go`: `NewStarlarkHandler(spec StarlarkSpec, proxy ProxyCaller) (*StarlarkHandler, error)`(`def run(input):`, `connector.call` `<= 64 KiB` / 16회, `json`/`base64`/`hex` wrapper `1 MiB` 상한, 허용 도메인 오류 승격) 및 256-엔트리 크기 제한 맵 구현.
*   `internal/handlers/wasm.go`: `(*WASMRuntime).ValidateAndCompile(ctx, wasmBytes []byte, abi string) (blobDigest string, err error)`, `NewLazyHandler` `"side_effecting"` 허용, `conductor:function/v2` 비재진입 ABI(`context.Context`로 실행 메타 및 `ProxyCaller`/`DelegationToken` 전달, `uint64(uint32(...))`, `<= 64 KiB`/`>= 256 KiB`, `mod.CloseWithExitCode(ctx, 1)` 시 `dealloc` 미호출) 및 컴파일 캐시 + 세마포어(32) 구현.
*   `internal/executions/executions.go`: `NewServiceWithRuntime(store, registry, loader, exchanger, proxy) (*Service, error)` 추가(`NewService(store, registry)`는 4단계 전까지 호환 유지). `Execution`/`ExecutionRequest`에 `WorkspaceID`, `CredentialRef`, `SubjectToken` (`json:"-"`), `DelegationToken` (`json:"-"`), `DelegationExpiresAt`, `Priority`, `CallbackURL` 반영(커스텀 `MarshalJSON`에서도 `SubjectToken`/`DelegationToken` 제외), `PrecheckBatch` 구현, `Fail`은 `GetExecution` → `GetExecutionRequestByKey(ctx, exec.WorkspaceID, exec.ExecutionRequestID)`로 수정(및 `Fail`/`finishLease`/`waitForTerminal`/`Cancel`의 `"timed_out"` 분기를 `"failed"` [`deadline_exceeded`]로 통일), `Events(ctx, ws, id string, limit, offset int)` 페이지네이션 및 워크스페이스 스코프 적용, `checkIdempotency`는 `GetExecutionRequestByKey` 수정, `sideEffectDispatched == false` 사전 부작용 `retry_wait` 재시도 및 `"payload.echo"`/`"connector.invoke"` 예약 구현.

### 4단계: HTTP 통합과 전환 검증

등록·조회·삭제, OCI 업로드, 동기 실행, 워커 리스, 이벤트 배치를 통합하고 구형 스크립트와 직접 자격증명 보관 경로를 걷어내는 계획이었다.
당시에는 짧은 워커 경로까지 제거하려 했으나 v0.13.0에서는 별칭으로 남아 있다.

검증 목표는 워크스페이스 간 조회 차단, 위임 실패 시 실행 차단, 이벤트 배치의 원자성과 멱등성,
게스트 오류 처리, 리스 경합, 저장 크기 경계, 전체 단위·경쟁 상태 검사와 컨테이너 기동 확인이었다.
검증 결과를 기록한 문서는 아니다.
