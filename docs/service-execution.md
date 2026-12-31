# 서비스 계정 예약 실행 운영 가이드

**운영 기본값은 `off`다.** 격리 환경에서 두 실행기의 계정 매핑·직접 전달·철회·장애 시 차단을 확인한 뒤 조회부터 허용한다. 아래 절차와 마지막 절의 실제 검증 범위를 구분한다.

외부 스케줄러가 회차마다 한 번씩 제출한다. Conductor가 반복 일정을 생성하지 않는다. 사용자 세션이나 `delegationId`를 연장하는 경로도 아니다. 게이트웨이는 제출자를 증명하고, Grant는 서비스 계정 A의 함수 실행을 판정하며, GoAuthy는 소비자 B에게 소유자가 허용한 연결의 OAuth 자격증명을 전달한다.

## 1. 계정과 권한 준비

[설계의 담당 세션 검토 기록](../openspec/changes/authorize-scheduled-service-executions/design.md)은 Grant v0.29.1 (`5df75bf`)과 GoAuthy v0.8.28 (`0cfa7f4`) 기준이다. 아래는 그 계약과 [Grant 어댑터](../internal/executions/service_grant.go)·[GoAuthy 어댑터](../internal/connectors/service_goauthy.go)의 적용 방식이다. 배포된 버전의 동작을 확인한 증거와 구분한다.

1. **발급자**: 같은 논리 계정에 서로 다른 confidential client A와 B를 등록한다. 각각 HTTPS `POST /oidc/token`, Basic 인증, `client_credentials`, 고정 scope와 단일 resource를 사용한다. 허용 audience와 기본 audience를 해당 resource에 맞춘다. 실제 JWT의 `iss`, `sub`, 단일 `aud`, `azp`(client ID), 만료와 서명을 확인한다. `GOAUTHY_CLIENT_CREDENTIALS_MAP_SUB` 설정에 따라 실제 주체가 다를 수 있으므로 client ID를 임의로 `sub`에 복사하지 않는다. A와 B의 토큰·비밀·대상을 공유하지 않는다.
2. **A → Grant**: A의 실제 발급자·주체를 JWKS identity와 활성 서비스 계정 user에 매핑하고 조직 membership을 부여한다. 함수 provider에 활성 user-mode PEP를 두고 해당 조직의 불변 함수 버전에만 실행 역할을 부여한다. scope 자체는 역할이 아니다. 시도마다 함수 시작 직전에 `POST /api/v2/providers/{providerId}/authz/batch-check`로 A Bearer, `X-Organization-ID`, 별도 `X-Grant-App-Auth-Key`를 보낸다. 아래처럼 단일 항목만 요청한다. 기본 action은 `function.execute`이며 등록에 따라 `{providerId}.function.execute`도 가능하다. HTTP 200과 결과 한 건의 명시적 허용이 필요하다.
3. **B → GoAuthy**: B는 Grant 등록 없이 connections 대상과 `goauthy.connections.use`를 쓴다. 외부 연결 소유자가 해당 B에 대해 `allow_workload`를 승인해야 한다. 조직·논리 계정 간 B를 재사용하지 않는다. `grant_id`는 이 소비자에 대한 GoAuthy 동의 참조이지 Grant 정책 ID가 아니다. 호스트가 호출마다 B로 `POST /auth/v1/connection-grants/{grant_id}/credential`을 직접 요청한다. GoAuthy가 소비자·동의·소유자·연결 상태를 검사한다. 응답에 소비자나 주체가 그대로 돌아온다고 가정하지 않는다.
4. **호스트 → 공급자**: [호출 검사](../internal/connectors/service_credentials.go)는 등록된 메서드·URL·본문·계정과 응답 허용 필드를 적용한다. 전달된 OAuth2 Bearer의 grant/provider/account, 연결 세대, scope 집합, 동의 만료, 최소 자격증명 버전과 유효기간을 확인한다. 함수에는 토큰을 주지 않는다. 공급자 갱신은 GoAuthy 측 `allow_refresh` 및 공급자 정책에 달렸다. 이 경로는 refresh token 저장, 수동 갱신, API 키 전달, 상태 조회나 공급자 프록시를 제공하지 않는다.

```json
{"checks":[{"action":"conductor.function.execute","resource":{"provider":"conductor","type":"function","id":"daily-report@3"}}]}
```

Grant에는 B, 연결 참조, 본문 subject나 업무 작업을 보내지 않는다. 위 ID와 실제 함수 콘텐츠의 대응은 운영자의 서명 등록과 호스트 검사가 보장해야 한다. Grant 응답은 재사용 가능한 서명 증표가 아니다. 정상 호출 N회인 한 시도의 기대값은 Grant 판정 1회, GoAuthy 전달 요청 N회다. 토큰 발급 횟수는 별도다.

## 2. 전용 인스턴스 설정

[진입점](../cmd/conductor/main.go)은 `CONDUCTOR_SERVICE_CONFIG`가 **설정된 경우** [전용 런타임](../cmd/conductor/service_runtime.go)만 실행한다. 빈 값은 일반 모드로의 복귀가 아니다. 일반 인스턴스에는 변수를 설정하지 않는다. 서비스 DB는 일반 DB와 다른 영속 디렉터리와 접근 권한을 사용한다. 일반·구버전 워커에 서비스 볼륨을 마운트하지 않는다. 배포 식별자와 DB를 함께 유지한다.

다음은 설정 파일의 **형식 예**다. 도메인, ID, 공개 키 자리표시자와 경로를 실제 등록에 맞춘다. `grant_url`은 전체 판정 경로가 아닌 기본 URL이다. 비밀은 값 대신 접근 제한된 단일 행 파일의 경로만 지정한다.

```json
{
  "deployment": "reports",
  "database": "/var/lib/conductor-scheduled",
  "mode_file": "/run/control/mode",
  "certificate": "/run/tls/server.pem",
  "private_key": "/run/tls/server.key",
  "client_ca": "/run/tls/gateway-ca.pem",
  "submitters": {
    "spiffe://example/scheduler": {"organization":"org-1","submitter":"scheduler"}
  },
  "snapshot": "/run/registry/snapshot.jws",
  "snapshot_issuer": "reports-registry",
  "snapshot_key_id": "registry-1",
  "snapshot_public_key": "<base64url-without-padding>",
  "issuer": "https://auth.example.invalid",
  "jwks_file": "/run/trust/jwks.json",
  "authority_ca": "/run/trust/authorities.pem",
  "provider_ca": "/run/trust/provider.pem",
  "grant_url": "https://grant.example.invalid",
  "grant_action": "conductor.function.execute",
  "grant_provider": "conductor",
  "grant_audience": "https://grant.example.invalid",
  "pep_file": "/run/secrets/pep",
  "grant_clients": {"reports-a":"/run/secrets/a"},
  "consumers": {"reports-b":"/run/secrets/b"},
  "reconciled_bindings": {}
}
```

```sh
CONDUCTOR_SERVICE_CONFIG=/etc/conductor/scheduled.json \
CONDUCTOR_ADDR=:8443 CONDUCTOR_DB=/var/lib/conductor-general \
go run ./cmd/conductor
```

- `CONDUCTOR_DB`는 일반 DB와의 분리 확인용이다. 실제 서비스 큐는 JSON의 `database`를 쓴다. `authority_ca`는 발급자와 Grant 양쪽의 신뢰 체인을, `provider_ca`는 공급자의 신뢰 체인을 담는다. 생략하면 시스템 신뢰 저장소를 쓴다.
- 전용 게이트웨이에서 외부 신원 헤더와 사용자 인증 정보를 제거한다. TLS 1.3 이상, 신뢰 CA가 발급한 유효한 클라이언트 인증서와 URI SAN 하나가 필요하다. SAN 문자열을 조직·제출자 하나에 매핑한다. 권한이 다르면 인증서도 분리한다. 인증서 검증 실패는 TLS 단계에서 끝나고 매핑 누락·모호성은 401이다.
- 초기 설정이나 신뢰 자료 검증 실패 시 서버가 시작되지 않을 수 있다. 기동 후에는 등록된 인증서로 `GET /readyz`를 확인한다. 200은 등록 조회와 큐 모드가 접수 가능하다는 뜻이지 원격 발급·판정·전달 성공을 뜻하지 않는다. 비정상일 때 일반 인스턴스로 우회하지 않는다.

### 서명 등록 발행과 키 교체

[등록 구현](../internal/executions/service_binding.go)의 `ServiceSnapshot`을 완전한 목록으로 발행한다. `iss=snapshot_issuer`, `aud=deployment`, 증가하는 양의 `generation`, UTC `issued_at`·`expires_at`, `bindings` 배열을 넣는다. 비활성화할 항목은 다음 목록에서 제거한다. 전부 제거할 때는 빈 배열을 쓴다.

- 조직·워크스페이스·제출자·서비스 계정·예약·바인딩 참조와 리비전, 만료와 최대 유효시간, A 식별값, 함수 버전·소스·작업·고정 입력·리소스 ID, 연결 리비전과 B 및 동의 정보를 고정한다. `function_hash`는 `ServiceBinding.ContentHash()`로 계산하고 `rules`는 `function_rules`의 정확한 부분집합으로 제한한다. 함수 변경은 새 버전과 새 리소스 ID, 연결·바인딩 변경은 각각 새 리비전으로 발행한다. 발행 예는 [시험 발행기](../cmd/conductor/service_fixture_test.go)의 `scheduledFixture`를 참조한다.
- 발행자만 가진 Ed25519 개인 키로 보호 헤더 `alg=EdDSA`, `kid=snapshot_key_id`인 compact JWS를 만든다. 호스트에는 32바이트 공개 키를 패딩 없는 base64url로 배포한다. 동일 파일시스템에서 완성본을 원자 교체한다. 큐가 관측한 최고 세대보다 낮거나 같은 세대에 본문 바이트가 다르면 거부한다. 롤백도 이전 파일 복사가 아니라 새 세대로 발행한다.
- **운영 예시**: 유효기간 10분, 5분마다 새 세대 발행, 만료 2분 전 경보. 코드 고정 주기가 아니다. 시계를 동기화하고 모든 인스턴스의 배포 지연을 확인한다. 접수·배정·호출 과정에서 다시 읽으며 검증 실패 시 이전 캐시로 허용하지 않는다. 새 목록이 도착하기 전에는 철회를 알 수 없고 기존 서명본의 남은 유효시간만큼 지연될 수 있다.
- **필수 설정 파일 변경·유실 시 인스턴스는 준비 불가다.** 설정 JSON, 서버 인증서·개인 키, 클라이언트 CA, JWKS, PEP 키, 지정한 외부 CA 및 A·B의 모든 비밀 파일을 기동 시의 SHA-256과 비교한다. 읽기 실패나 내용 변경 시 준비 확인·등록 조회가 차단된다. 파일을 복구하고 변경본을 반영하려면 인스턴스를 재시작한 뒤 준비 상태를 확인한다. 동적 교체 대상인 모드 파일과 서명 스냅샷은 이 정적 검사에서 제외된다.
- 서명 신뢰 키는 한 번에 하나다. 접수를 막고 아래 중단 절차를 거쳐 새 키 ID·공개 키·더 높은 세대의 새 서명본을 함께 배포하고 재시작한다. 발급자 JWKS는 로컬 파일이며 자동 원격 갱신되지 않는다. 새 공개 키를 고유 `kid`로 먼저 추가하고 재시작해 검증한 뒤 구 키를 제거할 때도 재시작한다.

## 3. 접수, 중단과 복구

전용 주소에서만 `POST /v1/workspaces/{workspace}/executions`와 `Prefer: respond-async`를 사용한다. 일반 실행, 이벤트 수신, 외부 워커 폴링으로 라우팅하지 않는다. 다음은 고정 입력과 일치해야 하는 회차 예시다. 시각과 키는 실제 회차에 맞춰 발급한다.

```json
{
  "execution_request_id":"ws-report-20300101",
  "idempotency_key":"ws-report-20300101",
  "handler":"daily-report","handler_version":"3","operation":"read",
  "input":{"operation":"read"},"retry_policy":{"max_attempts":2},
  "deadline_at":"2030-01-01T01:10:00Z",
  "service_execution":{"schedule_id":"daily-report","scheduled_at":"2030-01-01T01:00:00Z","binding_ref":"daily-report","binding_revision":1}
}
```

예정 시각 전 접수해도 배정은 해당 시각부터다. 기한은 명시 기한과 예정 시각 + `max_age_seconds` 중 이른 쪽이다. 202의 `id`는 접수 확인이지 실행 허가가 아니다. 응답 유실 시 같은 회차와 두 키를 그대로 재전송한다. UTC 동치 시각과 JSON 키 순서는 동일하게 처리한다. 400은 형식·권한 혼합·기한, 403은 등록 범위·신규 회차의 고정 입력 불일치, 409는 권한이 확인된 동일 조직·워크스페이스·제출자·예약·UTC 시각의 기존 회차 입력 변경이나 키 충돌, 503은 준비·운영 상태를 확인한다. 같은 제출자 인증으로 위 경로 뒤에 `GET /{id}`, `GET /{id}/events`, `POST /{id}/cancel`을 사용한다.

| 모드 파일 값 | 운영 동작 |
|---|---|
| `off` | 신규 접수·배정·전송 차단. 파일 누락·잘못된 값도 이 모드다. 대기 행을 격리하는 절차와는 다르다. |
| `read_only` | 등록 규칙이 모두 GET인 바인딩부터 허용한다. 조회 성공과 거부를 모두 확인한다. |
| `enabled` | 쓰기는 대조 절차를 검증한 바인딩에만 허용한다. `reconciled_bindings`는 `{"<ServiceBinding.Digest()>":true}` 형식이다. 조직·계정·연결·리비전 등 서명된 바인딩 전체의 다이제스트를 키로 쓴다. 참조명이나 리비전만으로 승인하지 않는다. 등록 조회와 실행 시 확인하며 내용이 바뀌면 다시 검증하고 새 다이제스트로 설정을 교체한 뒤 재시작한다. |
| `draining` | 신규 접수·배정·전송을 막고 진행 중 실행을 취소하며 대기·재시도 회차를 격리한다. 미확정 쓰기는 결과 불명으로 남긴다. |

1. **정상 중단**: 스케줄러 제출을 멈추고 모든 인스턴스에 같은 `draining` 파일을 원자 배포한다. 시작 시와 이후 약 1초마다 읽으므로 파일 변경 즉시 중단됐다고 보지 않는다. 준비 응답 503과 함께 상태·이벤트에서 취소·격리·미확정 내역을 확인한다. 조회·취소 경로는 확인이 끝날 때까지 유지한다. 그 뒤 `off`를 적용하고 필요하면 프로세스를 종료한다. DB와 감사 기록을 보존하고 구버전 큐로 복사하지 않는다.
2. **개별 철회**: 예약 제출 중지 → 새 세대에서 바인딩 제거 → 진행 중·대기 실행 취소 → 영향 범위에 따라 A의 Grant 역할과 B의 소유자 동의를 각각 회수한다. 긴급 시 배포 완료를 기다리지 말고 취소한다. A만 철회하면 이미 허용된 시도 중 다음 호출은 Grant를 다시 묻지 않는다. 다음 시도는 재판정한다. B만 철회하면 다음 전달부터 차단해야 한다. 이미 전달된 토큰의 즉시 무효화, 전송된 요청의 취소, JWKS만으로 즉시 철회는 보장하지 않는다.
3. **결과 불명**: `failed`와 `error_class=outcome_unknown` 또는 해당 이벤트가 보이면 자동·수동 재전송을 멈춘다. 실행 ID, 시도·세대·호출 순번, 연결 리비전과 시각으로 공급자 거래 기록을 대조한다. 반영된 쓰기는 재실행하지 않는다. 미반영이 입증된 경우만 별도 승인된 복구 회차로 처리하고 불명확하면 보류한다. 새 키를 발급해 중복 방지를 우회하지 않는다.
4. **재개**: 동일 DB·배포 ID와 최신 서명본으로 시작한다. 격리된 회차가 자동 재개된다고 가정하지 않는다. 먼저 `read_only`에서 준비 상태, 다음 회차, 이전 감사 내역과 추가 전송 부재를 확인한다.

## 4. Kiri 격리 시험

[시험 진입점](../cmd/conductor/service_execution_test.go)의 `TestScheduledEndToEnd`는 인증·인가까지 대역이다. `TestScheduledLive`는 격리된 **실제 GoAuthy와 Grant**를 사용하지만 **업무 공급자는 로컬 HTTPS 대역**이다. 전용 네임스페이스에서 두 서비스의 HTTPS 이름을 해석하고 연결할 수 있는 Conductor 시험 환경을 사용한다. 운영 계정이나 실제 업무 토큰을 마운트하지 않는다.

1. 담당 세션에서 A에 `conductor.function.execute`를 `conductor/function`의 `connector.invoke@2`, `daily-report@3`에만 허용하고 `denied-report@3`에는 허용하지 않는다. B는 Grant에 등록하지 않고 시험용 OAuth 연결에 대한 소유자 동의를 준비한다.
2. 아래 파일을 시험 전용 디렉터리에 읽기 전용으로 마운트한다. 이름은 [live fixture](../cmd/conductor/service_fixture_test.go) 기준이다. 비밀값을 명령행·출력·증거 자료에 넣지 않는다.

| 상대 경로 | 내용 |
|---|---|
| `grant/url`, `grant/ca.crt`, `grant/org`, `grant/pep_key` | **전체** HTTPS URL(끝이 `/api/v2/providers/conductor/authz/batch-check`), PEM CA, 조직 ID, PEP 키 |
| `auth/issuer`, `auth/ca.crt`, `auth/jwks.json` | 발급자 HTTPS 기본 URL, PEM CA, 검증용 공개 JWKS |
| `auth/a_id`, `auth/a_secret`, `auth/a_sub`, `auth/a_aud`, `auth/a_scope` | A의 client ID·비밀·실제 주체·대상·범위 |
| `auth/b_id`, `auth/b_secret`, `auth/b_sub`, `auth/b_aud`, `auth/b_scope` | B의 독립된 값. 범위는 `goauthy.connections.use` |
| `auth/grant_id`, `auth/provider_id`, `auth/account_id`, `auth/owner_subject`, `auth/connection_generation` | 승인된 연결과 소유자의 식별값 |
| `auth/credential_version`, `auth/consent_expires_at_unix_ms`, `auth/scopes` | 정수 버전, 정수 밀리초 만료, 공급자 scope 목록(JSON 문자열 배열 또는 공백·쉼표 구분) |
| `auth/provider_token` | 로컬 대역이 전달값과 비교할 합성 시험용 토큰. 갱신으로 값이 바뀌면 이 비교도 실패한다. |

3. 저장소 루트에서 실행한다. 경로는 실제 마운트로 바꾼다. 환경 변수가 비면 **SKIP**이므로 성공 증거로 쓰지 않는다. 개별 판정 기록이 필요하면 `-v`를 추가한다.

```sh
CONDUCTOR_LIVE_DIR=/... go test ./cmd/conductor -run '^TestScheduledLive$' -count=1
```

시험은 임시 mTLS 인증서, 서명 등록, 별도 큐와 `read_only` 리스너를 만든다. 각 회차를 두 번 접수해 같은 ID와 조기 호출 부재를 확인하고 상태·이벤트를 읽는다. 다음은 **예상값**이며 각 실행은 한 번 시도한다.

| 함수 | 최종 상태 | Grant 이벤트 | 커넥터 이벤트 | 대역 GET /report |
|---|---|---:|---:|---:|
| `connector.invoke@2` | succeeded | 1 | 1 | 1 |
| `daily-report@3` (Starlark) | succeeded | 1 | 2 | 2 |
| `denied-report@3` | failed / grant_denied | 1 | 0 | 0 |

**증거의 범위:** 이벤트 수는 원격 HTTP 요청 수의 독립 실측이 아니다. GoAuthy·Grant 담당 세션의 비밀 제거된 기록과 대조한다. 이 시험만으로 실제 공급자의 수락, 등록자 로그아웃, 실행 중 역할·동의 철회, 갱신 중단, 장애·복구, 쓰기 대조까지 입증되지 않는다. 별도 격리 시험에서 확인할 때까지 미검증으로 남긴다. 시험 후 임시 리스너·큐 종료를 확인하고 전용 마운트와 시험 권한은 소유자별로 정리한다.

### Kiri 실측 기록

2026-12-30 UTC, Kiri linux/arm64 전용 네임스페이스에서 Conductor 작업본(기준 커밋 68c9a88)의 전용 TLS 리스너, 서비스 Rhiza 저장소, 워커와 실제 Grant v0.29.2를 사용했다. **GoAuthy는 담당 세션의 클러스터 접근 승인 대기 때문에 합성 발급·전달 서버로 대체했다.** 외부 공급자도 합성 HTTPS 서버다. 사용자 세션은 제출하지 않았다.

| 단계 | connector.invoke@2 | daily-report@3 (Starlark) | denied-report@3 | A 발급 / B 발급 / 연결 전달 |
|---|---|---|---|---|
| 역할 부여 | 성공, 조회 1회 | 성공, 조회 2회 | 거부 | 3 / 3 / 3 |
| 실행 역할 바인딩 두 건 철회 | 거부 | 거부 | 거부 | 3 / 0 / 0 |
| 복원 | 성공, 조회 1회 | 성공, 조회 2회 | 거부 | 3 / 3 / 3 |

각 단계에서 새 예약을 제출했다. 중복 제출은 같은 실행 ID였으며, 모든 회차는 예정 시각 이후 시도 1회·Grant 판정 1회였다. 거부 시 공급자 호출은 0건이다. 역할 철회는 활성 멤버십을 유지한 채 수행했다. Grant 담당 세션에서도 세 리소스의 직접 판정 결과를 대조했다. 모의 발급기의 발급·전달 수는 별도 기록에서 집계했다. 인증서 없는 클라이언트는 TLS 단계에서 거절됐다.

두 담당자가 새 Kiri 격리 환경에 실제 서비스와 위 파일 이름을 키로 하는 전용 Secret `conductor-auth`, `conductor-grant`를 제공한 경우 저장소 루트에서 `sh scripts/kiri-service-execution.sh <시험-네임스페이스>`로 실연동 시험을 실행한다. 스크립트는 전용 시험 Pod만 만들고 정리한다. 서비스와 시험 계정은 담당자와 별도로 정리한다. 실제 GoAuthy의 로그아웃·동의·갱신 검증 범위는 아래 후속 기록을 참조한다. 운영 전환 근거로 사용하지 않는다.

시험 종료 후 전용 네임스페이스와 시험 발급기·임시 파일 삭제를 확인했다. Grant 담당자도 전용 자원과 포트 포워딩 정리를 확인했다.

### 실연동 회귀 시험 방법

`sh scripts/kiri-service-execution.sh <격리-네임스페이스> <모드>`로 한 번에 한 조건을 확인한다. 매번 새 시험 Pod와 격리된 Rhiza 큐에서 같은 회차를 두 번 제출하고 실행 ID, 예정 시각, 시도별 감사 순서 및 공급자 호출 횟수를 대조한다. 정상 모드 이외에는 시험 전용 HTTP 관측기에서 실제 토큰 발급·판정·전달의 순서와 상태도 대조한다. 관측 로그에는 비밀값과 URL, 본문을 남기지 않는다. 단순히 요청이 실패했다는 사실만으로 음성 시험을 통과시키지 않는다.

| 모드 | 사전 상태와 검증 |
|---|---|
| `normal` (기본) | 두 함수에만 권한을 부여한다. 직접 호출 1회, Starlark 조회 2회, 미허용 함수는 0회여야 한다. |
| `provider_denied` | 시험 공급자가 전달된 인증값 일치를 확인한 뒤 403을 반환한다. 자격증명 전달 거부와 구분한다. |
| `role_revoke` | 담당자가 준비한 시험 전용 신호를 통해 첫 조회 중 역할을 철회한다. 두 번째 조회에 시험 공급자가 503을 반환하고 새로운 시도에서 Grant가 거절해야 한다. |
| `grant_denied` | 역할을 철회한 상태에서 세 함수 모두 판정이 명시적으로 거부되어야 한다. |
| `delivery_denied` | 정상 B 토큰을 발급하되 GoAuthy가 연결 전달을 거절해야 한다. |
| `delivery_unauthorized` | B 토큰 발급은 성공한 뒤 전달 경로가 401을 반환해야 한다. B 토큰 발급 자체가 거부되는 경우와 별개다.
| `consumer_disabled` | B 발급이 거절되어 전달 요청과 공급자 호출이 없어야 한다. |
| `grant_unavailable`, `connector_unavailable` | 각각 Grant 판정 경로와 GoAuthy 전달 경로의 5xx를 요구한다. |
| `grant_disconnected`, `issuer_disconnected` | 각각 A 토큰 발급 후 판정 연결 실패, A 토큰 발급 연결 실패를 요구한다. |

`role_revoke`만 별도 Secret `conductor-revoke`의 `url`, `ca.crt`, `key`를 마운트한다. 관리 토큰 대신 고정된 시험 계정의 역할만 철회하는 단발성 HTTPS 신호를 사용한다. 수신 측은 철회 적용을 확인한 뒤 204를 반환해야 한다. 시험 Pod 라벨은 `conductor-test: role-revoke`이다. 나머지 모드도 밑줄을 하이픈으로 바꾼 라벨을 사용한다. 스크립트는 역할 부여·복원, 동의 변경, 실제 서비스 장애 주입을 수행하지 않는다. 이 조건들은 담당자가 별도로 조성하고 복구를 확인해야 한다.

### Kiri 실측: 두 인증 서비스 동시 연결 (2026-12-30 UTC)

- 범위: Kiri linux/arm64, 격리 namespace `conductor-sa-live-82a`, Conductor 작업본(기준 68c9a88), GoAuthy v0.8.28, Grant v0.29.2. 실제 서비스의 HTTPS 토큰 발급, JWKS 검증, 단일 함수 판정과 자격증명 전달을 사용했다. 공급자만 테스트용 HTTPS 서버다. 초기 연결 동의는 담당자가 시험 데이터로 설정했다. 시험 서버는 받은 Bearer가 승인된 시험 공급자 값과 일치할 때만 정상이나 지정한 403·503을 반환한다.
- Grant 담당자는 서비스 계정 A가 활성 멤버이고 별도 관리 계정과 다름을 확인했다. B는 연결 전용이다. 역할 구성 중 먼저 보낸 첫 요청은 거절됐다. 역할 구성이 끝난 후 허용·거절 조합으로 재시험했다.

| 관측 시점 | 시험과 결과 |
|---|---|
| 19:21 | `normal`: 직접 호출 1건과 Starlark 조회 2건 성공. 함수마다 시도 1회, 함수 시작 직전 Grant 1회. 거절 대조군은 함수 시작 및 공급자 호출 0건. 동일 회차 재접수 ID 일치. |
| 19:21 | `provider_denied`: 허용된 두 함수에서 A 발급 → Grant 허용 → B 발급 → 실제 전달 200 → 공급자 403. 각각 첫 호출에서 중단, 분류는 `provider_denied`. |
| 19:23 | `role_revoke`: 첫 공급자 응답 직전 Grant 담당자가 A의 두 바인딩을 삭제하고 3개 모두 거부됨을 확인한 뒤 신호 204를 반환했다. 첫 시도는 공급자 200, 두 번째 B 발급과 전달 200, 공급자 503으로 종료했다. 재시도는 새 A 발급과 Grant 거절만 관측됐다. 두 시도 합계 함수 시작 1회, Grant 2회, B 발급·전달·공급자 각각 2회. |
| 19:23 | `grant_denied`: 철회 상태의 세 회차 모두 A 발급과 단건 판정만 수행. 함수 시작·B 요청·공급자 호출 각 0건. 역할 두 건을 복원했다. |
| 19:25~19:27 | 두 연결 경로의 정상 → 연결 불가 → 정상 복구를 확인했다. GoAuthy 발급 연결 불가 시 A 발급에서 중단, Grant 연결 불가 시 A 발급 이후 판정 연결에서 중단했다. 각 경로 3건 모두 `grant_unavailable`, 공급자 0건. 복구 후 경로별 성공·성공·거부, 공급자 1·2·0건. |

장애 시험 상세: Grant 담당자의 HTTPChaos 시험은 503을 주입하지 못해 실측 성공으로 계산하지 않았다. 별도 시험에서는 프로젝트의 격리 Chaos Mesh 컨트롤러와 PodChaos로 **Conductor 시험 전용 TCP 릴레이 Pod 한 개만** 종료했다(주입 횟수 1 확인). 각 시험 Pod에서 한 대상만 동일 TLS 호스트명의 릴레이로 라우팅했다. 인증 서비스 자체는 중단하지 않았다. 실험 삭제 후 동일한 릴레이와 경로를 복원하고 정상 시험을 반복했다. 이는 연결 단절 검증이며 서버 내부 장애나 5xx 검증이 아니다. 두 서비스의 5xx는 별도 대역으로 확인했다.

GoAuthy 담당 세션은 별도 발급 시험에서 `MAP_SUB` 두 설정에 따른 실제 주체 차이를 확인했다. Conductor는 클라이언트 ID를 주체로 추정하지 않고 등록된 실제 주체에 대조한다. Kiri에서 `TestServiceContractConsumerSubject`, `TestServiceContractHistoricalPins`로 두 형태의 일치·불일치, 조직 간 B 혼용, 제거 후 재등록, 연결 세대·리비전 역행을 시험했다. 이 두 테스트의 발급 데이터와 등록 문서는 합성이다. 같은 Kiri에서 기존 사용자 교환, 위임 수명주기, 불투명 위임 참조 및 OAuth 전달 회귀 시험도 통과했다. 기존 위임 API에 실서비스 계정을 새로 등록한 것은 아니다.

**격리 재시험 절차:** 로그아웃 시험은 `CONDUCTOR_TEST_PROFILE=logout sh scripts/kiri-service-execution.sh <격리-네임스페이스> normal`로 실행한다. 이 프로필은 `conductor-auth-logout-probe`와 `conductor-grant-probe`만 함께 마운트한다. 기존 발급자와 다른 JWKS·A 주체에 대해 별도 Grant 저장소와 PEP 키를 사용한다. 같은 소유자의 로그인·로그아웃 및 동의 유지가 확인된 뒤에만 회차를 접수한다. 시험용 비밀은 출력하거나 결과 자료로 보관하지 않는다.

초기 시험 중 GoAuthy 담당 측의 별도 작업자가 시험용 bootstrap Secret의 인코딩된 값을 도구 출력에 남겼다. 기존 GoAuthy 네 개를 중단하고 해당 Service의 endpoint 부재를 확인했다. 이전 발급본을 사용하던 Grant 인스턴스와 시험 Pod도 제거했다. 서비스 중단만으로 이미 발행한 JWT 자체가 무효화된다고 보지 않는다. 해당 발급자를 다시 신뢰하지 않고 새 자료로 격리 재시험한다.

### 새 발급자에서 소유자 로그아웃 후 재시험

2026-12-30 19:50 UTC. 담당 세션은 기존 시험용 비밀 폐기, 별도 CA·서명 키·저장소·시험 계정으로 교체, 이전 네 인스턴스 중지를 확인했다. 새 GoAuthy와 독립된 Grant 저장소를 사용했다. A는 단일 Grant 대상 토큰을 사용하는 활성 일반 멤버로, 실행 바인딩은 정확히 두 개다. 별도 관리 계정만 소유자다. B는 Grant에 등록하지 않았다.

GoAuthy 담당자가 실제 연결 소유자의 로그인과 로그아웃, 종료된 세션 거절(401), 동의 유지 및 B의 직접 전달(200)을 확인한 뒤 Conductor가 `logout` 프로필로 새 예약을 제출했다. 사용자 토큰이나 위임 참조를 전달하지 않았다. 직접 조회 1건과 Starlark 조회 2건이 성공했다. 미허용 버전은 공급자 호출 없이 거부됐다. 별도 공급자 거절 시험에서는 두 허용 함수 모두 A 발급·Grant 허용·B 발급·전달 200을 거친 다음 시험용 공급자 403을 받아 `provider_denied`로 기록했다.

19:55 UTC, 연결과 동의를 유지한 채 GoAuthy 담당자가 B만 비활성화했다. 관리 조회에서 비활성 상태, 토큰 발급에서 401을 확인했다. Conductor의 `consumer_disabled` 시험에서 허용 함수 두 건은 각각 `A grant_true B_denied`로 종료했다. 자격증명 전달 및 공급자 호출은 없었다. 미허용 함수는 `A grant_false`에서 중단했다.

19:57 UTC, B를 다시 활성화하자 토큰 발급은 200으로 복구됐지만 기존 동의로 전달은 401이었다. GoAuthy 담당자가 확인한 원인은 비활성화로 인한 소비자 세대 변경이다. 두 함수 모두 `A grant_true B delivery_401` → `delivery_denied`, 공급자 호출 0건이었다. **재활성화만으로 이전 세대의 동의를 복원하지 않는다.** 새 세대에 맞게 다시 동의하고 등록 정보를 갱신해야 한다. 이는 명시적 동의 철회와 구분한다.

`TestServiceContractDeliveryBoundary`에서는 미지원 방식과 잘못된 대상·범위·소비자 설정을 HTTP 요청 전에 차단했다. 전달 거부 시 발급과 직접 전달 외의 요청이 없음을 검사했다. 상태 조회·수동 갱신·프록시·API 키 전달로 대체하지 않는다. 이 경로 검사는 대역을 사용했다.

20:05 UTC, 동일 소유자가 로그인한 뒤 새 세대의 동의를 만들고 로그아웃하자 정상 시험의 공급자 호출이 1·2·0건으로 복구됐다. 종료 세션 재사용은 401이었다. GoAuthy의 원본 동의 생성 API는 이 시험 사용자 세션을 거부했다. 담당자가 인증된 소유자 세션을 확인하는 시험 도우미에서 `CreateUseGrant`를 호출해 201을 확인했다. 따라서 **공식 동의 생성 HTTP 경로가 검증된 것은 아니다**. 토큰 발급과 자격증명 전달은 실제 HTTP 경로다.

20:08 UTC, GoAuthy 담당자가 소유자 로그인 후 시험 도우미에서 해당 ID에만 `RevokeUseGrant`를 호출했다. 해당 동의만 철회됐고 리비전이 증가했다. 다른 동의는 불변이었다. B 발급 200, 자격증명 전달 401을 확인했다. Conductor의 `delivery_unauthorized` 재시험에서 두 허용 함수 모두 `A grant_true B delivery_401` → `delivery_denied`였고, 미허용 함수는 `A grant_false`였다. 세 함수 모두 공급자 호출은 0건이었다.

### 갱신과 철회 경합: 두 경계의 검증

GoAuthy 담당자가 Kiri에서 공급자 통신을 대역으로 교체한 별도 시험 빌드로 HTTP 요청을 보냈다. 아래 횟수는 **공급자 토큰 갱신** 횟수이며 Conductor의 외부 업무 호출 횟수가 아니다.

| 조건 | 관측 |
|---|---|
| 대상 또는 범위 오류 | 토큰 발급 시 각각 400 `invalid_target`, 400 `invalid_scope`. 갱신 0회. |
| 외부 토큰 만료, 갱신 불허 | 전달 404, 갱신 0회, 자격증명 미전달. |
| 정상 자동 갱신 | 전달 200, 버전 2. |
| 자동 갱신 도중 동의 철회 | 갱신 1회, 전달 502 → 재요청 401. 버전 1과 `uncertain` 유지, 새 토큰 저장·전달 없음. |

별도 GoAuthy 시험에서는 다른 소비자, 워크로드 동의 부재, 만료·철회 시 401을 확인했다. GoAuthy 자체 `TestManagedDeliveryEligibility/revoked-during-refresh`도 통과했다. Conductor에서는 [TestScheduledRefreshRevocation](../internal/executions/service_revocation_test.go)으로 실측한 502 → 401을 HTTP 대역에서 재현했다. 최초 `connector_unavailable` 후 예약 재시도에서 `delivery_denied`로 종료했다. Grant 판정·B 발급·직접 전달은 각각 2회, 업무 호출은 총 0회였다. 갱신 경합은 두 경계를 나눠 시험한 것으로, 단일 예약이 실제 공급자에서 갱신하는 동안 철회한 시험은 아니다.

**시험 종료:** GoAuthy v0.8.28 원본 핸들러에 시험 데이터·제어 도우미와 공급자 통신 대역을 주입했다. 운영 이미지 그대로의 시험은 아니다. 각 담당자가 시험 자원·임시 자료·포트포워딩을 정리했다. 전용 네임스페이스에서 기본 서비스 계정과 루트 CA 외 시험 자원이 남지 않았는지 확인하고, UID 대조 후 네임스페이스를 삭제해 부재를 확인했다.
