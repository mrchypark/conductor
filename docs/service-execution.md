# 서비스 계정 예약 실행 운영 가이드

Conductor는 독립 오픈소스다. 반복 일정은 외부 스케줄러가 관리하고 회차마다 Conductor에 실행을 제출한다. **기본값은 `off`다.** 두 실행기에서 계정 매핑과 자격증명 전달, 철회·장애 시 차단을 확인한 뒤 `read_only`부터 사용한다.

게이트웨이는 제출자를 인증한다. 호스트는 한 서비스 계정에 서로 다른 두 기밀 클라이언트를 연결한다. **A는 시도마다 함수 실행 권한을 확인하고, B는 커넥터 호출마다 연결 자격증명을 받는다.** 사용자의 로그인 상태나 `delegationId`에 의존하지 않는다. 정상 호출 N회에 실행 판정은 1회, 자격증명 전달 요청은 N회다. 토큰 발급은 별도다.

## 1. 연동에 필요한 HTTP 계약

OAuth 2.0의 클라이언트 자격증명 방식(RFC 6749), 리소스 표시자(RFC 8707), Bearer 인증(RFC 6750)을 사용한다. **아래 고정 경로, JWT 추가 제약, 실행 판정과 연결 전달 API, 전용 헤더와 scope는 비표준 연동 계약이다.** OAuth 지원만으로는 충분하지 않다. [설계](../openspec/changes/authorize-scheduled-service-executions/design.md)와 다음 구현을 기준으로 연동 가능 여부를 확인한다.

### 공통 토큰 발급

[발급 어댑터](../internal/connectors/service_goauthy.go)는 같은 HTTPS `issuer`의 `POST /oidc/token`에 클라이언트별 HTTP Basic 인증과 `application/x-www-form-urlencoded` 본문을 보낸다. 필드는 `grant_type=client_credentials`, 단일 `resource`, `scope`다. A와 B의 ID·비밀·대상·토큰을 공유하지 않는다.

- HTTP 200 응답에 `access_token`과 `token_type`(Bearer, 대소문자 무관)이 필요하다. `refresh_token`은 허용하지 않으며 `scope`가 있으면 요청값과 같아야 한다.
- JWT 헤더의 `alg`는 `RS256`, `ES256`, `EdDSA`, `PS256`만 허용한다. `kid`는 비어 있지 않은 문자열이어야 한다. [실행기의 키 선택 규칙](../cmd/conductor/service_runtime.go)에 따라 고정한 JWKS에서 같은 `kid`를 가진 키가 정확히 하나여야 하며, 그 키는 유효한 공개 키여야 한다. JWK의 `use`와 `alg`가 비어 있지 않다면 각각 `sig`와 JWT 헤더의 `alg`여야 한다.
- JWT 서명과 `iss`, 실제 `sub`, 단일 `aud`, `exp` 및 `azp`(클라이언트 ID)를 확인한다. `sub`를 클라이언트 ID로 추정하지 않는다. `scope`, `client_id`, `resource`, `grant_type` 클레임이 있으면 각각 등록값이나 요청값과 일치해야 한다.

### A: 함수 시작 직전 실행 판정

[판정 어댑터](../internal/executions/service_grant.go)는 `grant_audience`와 바인딩의 `grant_scope`로 A 토큰을 받는다. 이 scope 자체는 실행 권한이 아니다. 인가 서버는 A의 발급자와 주체를 기준으로 해당 조직에서 활성 상태인지, 해당 함수 버전에 실행 역할이 있는지 판정해야 한다.

`grant_url`에 `/api/v2/providers/{providerId}/authz/batch-check`를 붙여 POST한다. `Content-Type: application/json`, `Authorization: Bearer <A>`, `X-Organization-ID`, 별도 애플리케이션 인증용 `X-Grant-App-Auth-Key`를 보낸다. 경로의 `providerId`와 본문의 `resource.provider`는 `grant_provider`다. `grant_action`은 **`function.execute`(생략·빈 값의 기본값) 또는 `{providerId}.function.execute`**만 허용한다.

```json
{"checks":[{"action":"conductor.function.execute","resource":{"provider":"conductor","type":"function","id":"daily-report@3"}}]}
```

요청은 `checks` 한 건이다. 주체, B, 연결 참조나 업무 작업을 본문에 넣지 않는다. **응답은 HTTP 200에 `{"results":[{"allowed":true}]}`처럼 `results`가 정확히 한 건**이어야 한다. 최상위나 결과의 `error` 필드는 허용하지 않는다. [별도 위임 검사](../internal/executions/delegated_check.go)의 단건 응답 `{"allowed":true}`만으로는 실행하지 않는다. 판정은 재사용할 수 없으며 불변 리소스 ID와 실제 함수 콘텐츠의 일치는 서명 등록과 호스트 검사가 보장한다.

### B: 호출별 자격증명 전달

B는 실행 판정용 등록이 필요 없다. 연결 소유자가 해당 소비자의 워크로드 사용을 승인해야 한다. 다른 조직이나 논리 계정과 B를 공유하지 않는다. [호스트 검사](../internal/connectors/service_credentials.go)는 `consumer.audience`와 `delivery.resource`의 일치 및 **`consumer.scope`의 고정값 `goauthy.connections.use`**를 요구한다. 공급자 권한 목록인 `delivery.scopes`와 구분한다.

발급자의 `POST /auth/v1/connection-grants/{grant_id}/credential`에 `Authorization: Bearer <B>`를 보내며 본문은 비운다. A 토큰과 PEP 키는 보내지 않는다. `grant_id`는 소비자별 동의 참조이지 실행 정책 ID가 아니다. 전달 서버가 소비자·동의·소유자·연결 상태를 확인해야 한다. [응답 디코더](../internal/connectors/oauth_delivery.go)는 HTTP 200 본문에 다음 11개 필드만 허용한다. 누락·중복·추가 필드와 null은 거부한다.

| 필드 | 요구값 |
|---|---|
| `kind`, `token_type`, `access_token` | 각각 `oauth2`, `Bearer`, 유효한 공급자 토큰. B 토큰이나 클라이언트 비밀과 달라야 한다. |
| `grant_id`, `provider_id`, `account_id`, `connection_generation` | 등록값과 같은 문자열 |
| `scopes`, `credential_version` | 등록된 범위와 같은 문자열 집합을 담은 배열, 등록 버전 이상의 정수 |
| `token_expires_at_unix_ms`, `consent_expires_at_unix_ms` | 현재보다 늦은 Unix 밀리초 정수. 동의 만료는 등록값과 일치해야 한다. |

호스트는 등록한 메서드·URL·본문·계정과 응답 허용 필드를 적용한다. 함수에는 토큰을 주지 않는다. 공급자 토큰 갱신은 소유자의 갱신 동의와 공급자 정책에 달렸다. Conductor는 이 경로에서 갱신 토큰 저장, 수동 갱신, API 키 전달, 별도 상태 조회나 공급자 프록시를 지원하지 않는다.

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
  "grant_url": "https://policy.example.invalid",
  "grant_action": "conductor.function.execute",
  "grant_provider": "conductor",
  "grant_audience": "https://policy.example.invalid",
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

- `CONDUCTOR_DB`는 일반 DB와의 분리 확인용이다. 실제 서비스 큐는 JSON의 `database`를 쓴다. `authority_ca`는 발급자와 인가 서버 양쪽의 신뢰 체인을, `provider_ca`는 공급자의 신뢰 체인을 담는다. 생략하면 시스템 신뢰 저장소를 쓴다.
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

예정 시각 전 접수해도 배정은 해당 시각부터다. 기한은 명시 기한과 예정 시각 + `max_age_seconds` 중 이른 쪽이다. 202의 `id`는 접수 확인이지 실행 허가가 아니다.

[서비스 큐](../internal/storage/service_store.go)에서 회차는 `(workspace_id, schedule_id, scheduled_at_utc)` 조합으로 식별한다. `idempotency_key`는 워크스페이스 안에서, `execution_request_id`는 서비스 DB 전체에서 유일해야 한다. 조직과 제출자는 유일성 범위를 나누지 않는다.

응답이 유실되면 같은 회차에 두 키와 요청 내용을 그대로 재전송한다. UTC로 환산한 시각이 같거나 JSON 키 순서만 다르면 같은 값으로 본다. 접수 권한 확인 후 기존 회차의 두 키, 요청 지문, 조직, 제출자, 바인딩 참조·리비전, 쓰기 여부, 최대 시도 횟수가 모두 일치하면 기존 `id`를 반환한다. 하나라도 다르거나 다른 회차와 키가 충돌하면 409를 반환한다.

400은 형식·권한 혼합·기한, 403은 등록 범위·신규 회차의 고정 입력 불일치, 503은 준비·운영 상태를 확인한다. 같은 제출자 인증으로 위 경로 뒤에 `GET /{id}`, `GET /{id}/events`, `POST /{id}/cancel`을 사용한다.

| 모드 파일 값 | 운영 동작 |
|---|---|
| `off` | 신규 접수·배정·전송 차단. 파일 누락·잘못된 값도 이 모드다. 대기 행을 격리하는 절차와는 다르다. |
| `read_only` | 등록 규칙이 모두 GET인 바인딩부터 허용한다. 조회 성공과 거부를 모두 확인한다. |
| `enabled` | 쓰기는 대조 절차를 검증한 바인딩에만 허용한다. `reconciled_bindings`는 `{"<ServiceBinding.Digest()>":true}` 형식이다. 조직·계정·연결·리비전 등 서명된 바인딩 전체의 다이제스트를 키로 쓴다. 참조명이나 리비전만으로 승인하지 않는다. 등록 조회와 실행 시 확인하며 내용이 바뀌면 다시 검증하고 새 다이제스트로 설정을 교체한 뒤 재시작한다. |
| `draining` | 신규 접수·배정·전송을 막고 진행 중 실행을 취소하며 대기·재시도 회차를 격리한다. 미확정 쓰기는 결과 불명으로 남긴다. |

1. **정상 중단**: 스케줄러 제출을 멈추고 모든 인스턴스에 같은 `draining` 파일을 원자 배포한다. 시작 시와 이후 약 1초마다 읽으므로 파일 변경 즉시 중단됐다고 보지 않는다. 준비 응답 503과 함께 상태·이벤트에서 취소·격리·미확정 내역을 확인한다. 조회·취소 경로는 확인이 끝날 때까지 유지한다. 그 뒤 `off`를 적용하고 필요하면 프로세스를 종료한다. DB와 감사 기록을 보존하고 구버전 큐로 복사하지 않는다.
2. **개별 철회**: 예약 제출 중지 → 새 세대에서 바인딩 제거 → 진행 중·대기 실행 취소 → 영향 범위에 따라 A의 실행 역할과 B의 소유자 동의를 각각 회수한다. 긴급 시 배포 완료를 기다리지 말고 취소한다. A만 철회하면 이미 허용된 시도 중 다음 호출에서 실행 권한을 다시 확인하지 않는다. 다음 시도는 재판정한다. B만 철회하면 다음 전달부터 차단해야 한다. 이미 전달된 토큰의 즉시 무효화, 전송된 요청의 취소, JWKS만으로 즉시 철회는 보장하지 않는다.
3. **결과 불명**: `failed`와 `error_class=outcome_unknown` 또는 해당 이벤트가 보이면 자동·수동 재전송을 멈춘다. 실행 ID, 시도·세대·호출 순번, 연결 리비전과 시각으로 공급자 거래 기록을 대조한다. 반영된 쓰기는 재실행하지 않는다. 미반영이 입증된 경우만 별도 승인된 복구 회차로 처리하고 불명확하면 보류한다. 새 키를 발급해 중복 방지를 우회하지 않는다.
4. **재개**: 동일 DB·배포 ID와 최신 서명본으로 시작한다. 격리된 회차가 자동 재개된다고 가정하지 않는다. 먼저 `read_only`에서 준비 상태, 다음 회차, 이전 감사 내역과 추가 전송 부재를 확인한다.

## 4. Conductor에서 검증하기

[시험 진입점](../cmd/conductor/service_execution_test.go)의 `TestScheduledEndToEnd`는 인증·인가와 공급자 모두 대역을 쓴다. `TestScheduledLive`는 토큰 발급·실행 판정·자격증명 전달에 실제 HTTPS 엔드포인트를 사용하되 **업무 공급자는 로컬 HTTPS 대역**이다. 운영 비밀과 실제 업무 토큰을 사용하지 않는다.

1. A의 `conductor.function.execute`를 `conductor/function`의 `connector.invoke@2`, `daily-report@3`에만 허용한다. `denied-report@3`은 거부 대조군이다. B에는 별도 연결 동의가 필요하다.
2. [시험 코드](../cmd/conductor/service_fixture_test.go)가 읽을 파일을 전용 디렉터리에 읽기 전용으로 준비한다. 비밀값을 명령행이나 기록에 남기지 않는다.

| 상대 경로 | 내용 |
|---|---|
| `grant/url`, `grant/ca.crt`, `grant/org`, `grant/pep_key` | **전체** HTTPS URL(끝이 `/api/v2/providers/conductor/authz/batch-check`), PEM CA, 조직 ID, PEP 키 |
| `auth/issuer`, `auth/ca.crt`, `auth/jwks.json` | 발급자 HTTPS 기본 URL, PEM CA, 검증용 공개 JWKS |
| `auth/a_id`, `auth/a_secret`, `auth/a_sub`, `auth/a_aud`, `auth/a_scope` | A의 client ID·비밀·실제 주체·대상·범위 |
| `auth/b_id`, `auth/b_secret`, `auth/b_sub`, `auth/b_aud`, `auth/b_scope` | B의 독립된 값. 범위는 `goauthy.connections.use` |
| `auth/grant_id`, `auth/provider_id`, `auth/account_id`, `auth/owner_subject`, `auth/connection_generation` | 승인된 연결과 소유자의 식별값 |
| `auth/credential_version`, `auth/consent_expires_at_unix_ms`, `auth/scopes` | 정수 버전, 정수 밀리초 만료, 공급자 scope 목록(JSON 문자열 배열 또는 공백·쉼표 구분) |
| `auth/provider_token` | 로컬 대역이 전달값과 비교할 합성 시험용 토큰. 갱신으로 값이 바뀌면 이 비교도 실패한다. |

3. Conductor 모듈 루트에서 실행한다. 경로는 실제 마운트로 바꾼다. `CONDUCTOR_LIVE_DIR`가 비면 **SKIP**이므로 성공 증거로 쓰지 않는다. 개별 판정 기록이 필요하면 `-v`를 추가한다.

```sh
CONDUCTOR_LIVE_DIR=/path/to/fixtures CONDUCTOR_LIVE_MODE=normal go test ./cmd/conductor -run '^TestScheduledLive$' -count=1
```

시험은 임시 mTLS 인증서, 서명 등록, 별도 큐와 `read_only` 리스너를 만든다. 각 회차를 두 번 접수해 같은 ID와 조기 호출 부재를 확인하고 상태·이벤트를 읽는다. 다음은 `normal`의 **예상값**이며 각 실행은 한 번 시도한다.

| 함수 | 최종 상태 | 실행 판정 이벤트 | 커넥터 이벤트 | 대역 GET /report |
|---|---|---:|---:|---:|
| `connector.invoke@2` | succeeded | 1 | 1 | 1 |
| `daily-report@3` (Starlark) | succeeded | 1 | 2 | 2 |
| `denied-report@3` | failed / grant_denied | 1 | 0 | 0 |

### 실패 조건별 확인 방법

`CONDUCTOR_LIVE_MODE`로 한 번에 한 조건을 선택한다. `normal`의 감사 이벤트 수는 원격 HTTP 요청 수를 독립적으로 측정한 값이 아니다. 나머지 모드는 시도별 감사 순서와 실제 HTTP 단계·상태, 공급자 호출 횟수까지 대조한다. 단순 요청 실패는 통과가 아니다.

| 모드 | 확인할 조건 |
|---|---|
| `provider_denied` | 전달 200 이후 공급자가 인증값을 확인하고 403을 반환한다. |
| `role_revoke` | Starlark 첫 조회 중 역할 철회 확인 신호 204를 받고 첫 조회 200, 두 번째 조회 503 이후 재시도에서 실행을 거부한다. |
| `grant_denied` | 세 함수 모두 A 발급 후 명시적으로 거부한다. |
| `delivery_denied`, `delivery_unauthorized` | B 발급 후 전달 거부를 확인한다. 후자는 401을 요구한다. |
| `consumer_disabled` | B 발급이 거절되어 전달·공급자 요청이 없다. |
| `grant_unavailable`, `connector_unavailable` | 각각 실행 판정과 자격증명 전달 경로의 5xx를 확인한다. |
| `grant_disconnected`, `issuer_disconnected` | 각각 A 발급 후 판정 연결 실패와 A 발급 자체의 연결 실패를 확인한다. |

`role_revoke`만 `revoke/url`, `revoke/ca.crt`, `revoke/key`를 추가로 읽는다. 관리 권한 대신 해당 역할만 철회하는 일회성 HTTPS 신호를 사용한다. 빈 본문의 POST에 별도 Bearer를 보내고 철회 확인 후 204를 기대한다. 시험 코드는 권한 복원이나 장애 주입을 수행하지 않는다. 시험 후 임시 리스너·큐 종료와 시험 권한·자료 정리를 확인한다.

### 로컬 회귀 시험

외부 서버 없이 모듈 루트에서 등록 제약과 전달 경계, 시도별 재판정을 확인한다.

```sh
go test ./internal/connectors ./internal/executions -run '^Test(ServiceContract(ConsumerSubject|HistoricalPins|DeliveryBoundary)|Scheduled(RoleRevocation|SecondReadCredentialFailure|RefreshRevocation))$' -count=1
```

[TestScheduledRefreshRevocation](../internal/executions/service_revocation_test.go)은 자격증명 전달 HTTP 대역이 처음에 502, 재시도에 401을 반환하도록 설정한다. 첫 시도는 `connector_unavailable`로 재시도를 기다리고, 다음 시도는 `delivery_denied`로 종료해야 한다. 실행 판정·B 토큰 발급·전달 요청은 각각 2회, 업무 공급자 호출은 0회여야 한다. 이 시험은 Conductor의 응답 처리만 검증하며 외부 서버의 토큰 갱신이나 동의 철회 처리는 검증하지 않는다.
