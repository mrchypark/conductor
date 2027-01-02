# 위임 참조로 함수 실행 권한 확인하기

사용자가 미리 허용한 작업을 큐에 넣고 **실행 시도마다** 권한을 다시 확인하려면
일반 서버에 위임 검사를 켜세요. 요청에는 사용자 토큰 대신 외부에서 발급받은
`delegationId`를 넣습니다. Conductor는 이 참조를 큐에 보관하지만 함수에는
전달하지 않습니다. 철회하면 다음 판정부터 차단할 수 있으며 이미 시작한 작업은
중단되지 않습니다.

이 검사는 함수 실행만 허용합니다. 커넥터 자격증명이 필요하면
[사용자 계정 연동](credential-provider-execution.md)을, 서비스 계정으로
예약 작업을 실행하려면 [별도 실행 모드](service-execution.md)를 참고하세요.
위임 검사만으로 호출자 인증, 함수 등록, 입력에 지정된 파일이나 결과 조회 권한을
확인할 수는 없습니다. 게이트웨이에서 이를 확인하고 서버 직접 접근을 막으세요.

## 1. 토큰 발급과 권한 판정 준비하기

- **토큰 발급**은 OAuth 2.0 `client_credentials` 방식입니다. 전용 기밀 클라이언트를
  등록하고 HTTP Basic 인증을 허용하세요. Conductor는 `TokenURL`에
  `grant_type=client_credentials`만 폼으로 보냅니다. `scope`, `resource`,
  `audience`를 따로 보내지 않으므로 단일 대상이 필요하면 발급자에서 기본값을
  정하고 판정 서비스에서 검증하세요. 응답에는 유효한 `access_token`과
  `token_type: "Bearer"`가 필요합니다.
- **위임 발급·철회**는 외부 서비스가 담당합니다. 조직, 클라이언트, 작업과 리소스를
  등록하고 사용자 동의를 받아 참조를 발급하세요. Conductor에는 발급·철회 API가
  없습니다.
- **실행 판정**은 OAuth 표준 엔드포인트가 아닌 별도 HTTP 계약입니다.
  [판정 클라이언트](../internal/executions/delegated_check.go)는 설정한
  `CheckURL`에 다음 형식으로 POST합니다. 경로는 예시지만 헤더 이름과 JSON
  필드명은 그대로 사용하세요. 정책 집행점(PEP) 인증 키는 OAuth 클라이언트
  비밀과 별개입니다.

```http
POST /delegated-check HTTP/1.1
Content-Type: application/json
Authorization: Bearer <service-access-token>
X-Grant-App-Auth-Key: <pep-key>
X-Organization-ID: org

{"delegationId":"REFERENCE","action":"execute","resource":{"provider":"demo","type":"function","id":"payload.echo@1"}}
```

토큰 발급부터 판정까지 제한 시간은 총 5초입니다. HTTP 200과 64 KiB 이하의
JSON 객체에서 `allowed`가 불리언 `true`일 때만 실행합니다. 문자열 `"true"`,
시간 초과, 리디렉션, 잘못된 응답은 허용하지 않습니다. RFC 7662 토큰 검사나
`aud` 확인이 필요하면 판정 서비스에서 수행하세요. Conductor가 직접 검사하지 않습니다.

## 2. 전용 인스턴스 설정하기

`CONDUCTOR_SERVICE_CONFIG`는 설정하지 마세요. 한 인스턴스에 워크스페이스,
함수와 버전, 작업, 조직, 권한과 리소스를 한 조합으로 고정합니다. 큐를 비우기
전에는 설정을 바꾸거나 다른 설정의 워커와 저장소를 공유하지 마세요.

아래는 내장 함수 `payload.echo@1`을 사용하는 예입니다. `Operation`은 실행 요청의
작업명으로 여기서는 빈 문자열입니다. `Action`은 외부에 등록한 권한 이름입니다.
두 URL은 실제 엔드포인트 전체를 지정하세요. HTTPS가 기본이며 숫자로 쓴
루프백 IP에만 HTTP를 허용합니다. 쿼리, 사용자 정보, 프래그먼트는 넣지 마세요.

```sh
export CONDUCTOR_DELEGATED_CHECK='{"TokenURL":"https://issuer.example/token","CheckURL":"https://policy.example/delegated-check","ClientID":"worker","OrganizationID":"org","Workspace":"ws","Handler":"payload.echo","Version":"1","Operation":"","Action":"execute","Resource":{"provider":"demo","type":"function","id":"payload.echo@1"}}'
```

`CONDUCTOR_DELEGATED_CLIENT_SECRET`에 클라이언트 비밀을,
`CONDUCTOR_DELEGATED_APP_KEY`에 PEP 키를 안전하게 주입하세요.
저장소 루트에서 새 로컬 데이터 경로로 서버를 시작합니다.

```sh
CONDUCTOR_WORKER_ID=local go run ./cmd/conductor -addr 127.0.0.1:18080 -db ./delegated-demo.db
```

## 3. 실행과 철회 확인하기

`REFERENCE`를 실제 참조로 교체하세요. `subject_ref`에는 `delegationId` 하나만
허용합니다. 값은 1~512바이트 문자열이며 공백, 탭, 개행을 넣지 마세요.
게이트웨이가 Conductor에 보낼 때 사용자 Bearer를 전달하지 말고
`credential_ref`도 함께 보내지 마세요.

```http
POST /v1/workspaces/ws/executions HTTP/1.1
Content-Type: application/json
X-Workspace-Id: ws

{"execution_request_id":"check-1","handler":"payload.echo","handler_version":"1","subject_ref":{"delegationId":"REFERENCE"},"input":{"probe":true}}
```

1. 동기 응답에서 `status: "succeeded"`를 확인하세요. 요청과 설정이 맞지 않으면
   외부 판정 전에 제출이 거절됩니다.
2. 외부에서 위임을 철회한 뒤 같은 참조로 `execution_request_id`만 `check-2`로
   바꿔 제출하세요. 동일 요청을 같은 ID로 다시 보내면 기존 결과가 반환됩니다.
3. `status: "failed"`와 `error.class: "authorization_denied"`를 확인하세요.
   통신 실패도 같은 결과이므로 철회를 검증하려면 판정 서비스의 HTTP 200과
   `{"allowed":false}`도 확인하세요.

비동기 실행은 `Prefer: respond-async`를 추가합니다. HTTP 202는 접수 결과입니다.
응답의 `id`로 `GET /v1/workspaces/ws/executions/{id}`를 조회하세요.
위임 모드에서는 외부 워커의 Poll을 사용할 수 없어 위 예시처럼
`CONDUCTOR_WORKER_ID`로 내장 워커를 켜야 합니다.

## 개발용 테스트

외부 서비스 없이 모의 발급자와 판정 서비스로 검사하려면 다음을 실행하세요.

```sh
go test -count=1 ./internal/executions -run '^TestOpaqueDelegation$'
```

[로컬 HTTP 테스트](../internal/executions/delegated_live_test.go)는 서버 실행 명령이
아닙니다. 별도로 띄운 발급자와 판정 서비스의 URL을 모두 숫자 루프백 IP로
설정하고 위 설정과 두 비밀값 외에 `CONDUCTOR_LOCAL_DELEGATION_ID`로 시험용
참조를 주입하세요. 임시 저장소와 대역 함수를 사용하며 실제 함수나 공개 HTTP
라우트를 호출하지 않습니다.

```sh
CONDUCTOR_LOCAL_EXPECT=allow go test -count=1 ./internal/executions -run '^TestDelegatedLocalHTTP$' -v
# 외부 서비스에서 같은 위임을 철회한 뒤 실행
CONDUCTOR_LOCAL_EXPECT=deny go test -count=1 ./internal/executions -run '^TestDelegatedLocalHTTP$' -v
```

`deny`는 명시적인 HTTP 200과 `allowed: false`를 요구합니다.
`CONDUCTOR_LOCAL_EXPECT`를 지정하지 않으면 이 테스트는 건너뜁니다.
