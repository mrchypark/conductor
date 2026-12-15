# 위임 실행 로컬 검증

전용 인스턴스 하나에 워크스페이스·함수 버전·작업·조직·권한 하나를 고정한다.
큐를 비우기 전에는 설정을 바꾸거나 다른 설정의 워커와 저장소를 공유하지 않는다.
기존 커넥터 토큰 교환과 함께 사용하지 않는다. 실행 인가만 검사하며 함수 입력의
개별 파일 접근이나 결과 조회를 허가하지는 않는다. 서비스 호출자 인증은 별도다.

발급자에서 단일 대상 전용 confidential client를 만들고 Basic 인증을 허용한다.
인가 서버에서 클라이언트를 등록하고 아래 권한으로 위임을 발급한다. 실제 포트,
경로, 조직, 제공자, 클라이언트와 권한은 등록값으로 바꾼다. 로컬 테스트는
숫자 루프백 주소만 허용한다. 다음 환경 변수는 비밀 주입 경로로 설정한다.

- CONDUCTOR_DELEGATED_CLIENT_SECRET: OAuth 클라이언트 비밀
- CONDUCTOR_DELEGATED_APP_KEY: 별도 PEP 키
- CONDUCTOR_LOCAL_DELEGATION_ID: 발급된 위임 참조

```sh
export CONDUCTOR_DELEGATED_CHECK='{"TokenURL":"http://127.0.0.1:18081/oauth/token","CheckURL":"http://127.0.0.1:18082/api/v2/providers/demo/authz/delegated-check","ClientID":"worker","OrganizationID":"org","Workspace":"ws","Handler":"payload.echo","Version":"1","Operation":"","Action":"execute","Resource":{"provider":"demo","type":"function","id":"payload.echo@1"}}'
CONDUCTOR_LOCAL_EXPECT=allow go test -mod=readonly ./internal/executions -run '^TestDelegatedLocalHTTP$' -count=1 -v
# 위임 소유자가 외부에서 DELETE /api/v1/orgs/{organizationId}/delegations/{delegationId} 실행
CONDUCTOR_LOCAL_EXPECT=deny go test -mod=readonly ./internal/executions -run '^TestDelegatedLocalHTTP$' -count=1 -v
```

테스트마다 임시 저장소에서 실제 동기 실행 경로를 호출한다. deny는 HTTP 200과
allowed:false를 명시적으로 요구한다. 장애나 4xx도 실행을 차단하지만 이 테스트에서는
철회의 근거로 인정하지 않는다. 매 검사 시 RFC 7662 호출과 단일 aud 검증은
인가 서버 측에서 확인한다. 이미 시작한 작업을 중단하지는 않는다.

## 서버로 실행

빈 DB 경로를 설정한다. 비동기 처리에는 CONDUCTOR_WORKER_ID를 지정한다.
위임 검사는 함수 실행만 보호하며 등록·조회·워커 API의 호출자를 인증하지 않는다.
인증·인가를 수행하는 게이트웨이 뒤에 배치하고 서버 직접 접근을 차단한다.

```sh
CONDUCTOR_WORKER_ID=local go run ./cmd/conductor -addr 127.0.0.1:18080 -db "$DB"
```

POST /v1/workspaces/ws/executions 요청에는 사용자 Bearer를 전달하지 않는다.
아래 참조를 실제 값으로 교체한다.

```json
{"execution_request_id":"check-1","handler":"payload.echo","handler_version":"1","subject_ref":{"delegationId":"REFERENCE"},"input":{"probe":true}}
```

철회 후에는 새 execution_request_id로 요청한다. 같은 ID는 기존 결과를 반환한다.
HTTP 코드만 보지 말고 status가 succeeded에서 failed로, error.class가
authorization_denied로 바뀌는지 확인한다. 외부 워커 Poll은 비활성화된다.
