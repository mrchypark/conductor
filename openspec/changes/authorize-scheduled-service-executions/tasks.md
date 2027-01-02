## 1. 계약 경계와 시험 준비

[설계서](design.md)와 [실행 인가](specs/service-execution-authorization/spec.md)·[연결 사용](specs/service-connector-credentials/spec.md)을 기준으로 한다. 1~5는 시험 대역으로 검증한다. 외부 계약 미확정 시 운영 경로는 비활성으로 둔다. 7절의 격리 검증 후에만 6.3 실연동을 완료한다.

- 구현 위치: cmd/conductor/service_{runtime,http}.go, internal/executions/service_*.go, internal/connectors/service_*.go, internal/storage/service_*.go. 일반 경로와 실행권을 공유하지 않고 전용 프로세스와 DB로 격리했다. 기존 main과 일반 요청·이벤트 파서에는 진입점 선택과 혼합 방지만 추가했다.
- 검증 범위: 1~5는 로컬 시험 대역과 서비스 DB로 검증한다. 6~7은 [운영 가이드와 재현 절차](../../../docs/service-execution.md)에 따라 로컬 대역 시험과 격리된 HTTPS 연동 시험을 구분한다.

- [x] 1.1 internal/executions/service_binding.go에 제출자·서비스 계정·조직·예약·함수 콘텐츠·연결 버전을 묶는 읽기 전용 등록 조회 경계를 정의한다. 다른 조직, 삭제, 버전 변경, 같은 버전의 소스 교체와 바인딩만으로 함수의 허용 작업·대상 범위를 확대하는 경우를 각각 거부하는지 검사한다.
- [x] 1.2 internal/executions/service_authorization.go에 서비스 계정 본인 판정 인터페이스를 정의한다. 워커 권한으로 대체하지 않으며 실제 sub가 다르면 차단한다.
- [x] 1.3 internal/connectors/service_credentials.go에 소비자·서비스 계정·연결·리비전·공급자·사용 범위가 일치해야 하는 전달 인터페이스를 정의한다. 항목별 불일치와 만료 응답마다 전달 서버 응답 이후 공급자 호출이 0건인지 확인한다.
- [x] 1.4 cmd/conductor/service_execution_test.go에 판정·전달·공급자 호출 순서와 횟수를 기록하는 시험 대역을 만든다. 지연, 거부, 응답 유실을 단계별로 재현하고 실제 외부 서비스로 요청이 나가지 않는지 검사한다.

## 2. 접수와 예약 회차

- [x] 2.1 cmd/conductor/main.go와 cmd/conductor/service_runtime.go에서 기본값을 off로 두고 전용 게이트웨이의 실행 제출은 POST /v1/workspaces/{workspace}/executions (Prefer: respond-async)만 지원 인스턴스로 라우팅한다. 일반 경로 및 구버전 우회를 막고 검증된 제출자 문맥만 받는다. 인증서 없는 직접 접근은 HTTP 응답 없이 TLS 단계에서 차단하고, TLS 성공 후 신뢰된 제출자 문맥 누락은 위조 헤더 유무와 무관하게 401, 필수 계약 미가동은 503으로 거절하고 일반 실행으로 전환하지 않는지 확인한다.
- [x] 2.2 cmd/conductor/service_http.go와 internal/executions/service_worker.go에서 service_execution을 엄격하게 해석한다. 중복 키·별칭 충돌·기한 초과·주체 덮어쓰기·사용자 토큰·delegationId 혼합은 400, 미허용 바인딩은 403이며 큐가 비어 있는지 검증한다.
- [x] 2.3 internal/storage/service_store.go에 일반 DB와 분리된 서비스 DB·큐를 만들고 동일 DB 설정을 거부한다. 회차(workspace, schedule_id, scheduled_at UTC), execution_request_id(전역), (workspace, idempotency_key)에 각각 UNIQUE 제약을 둔다. 실행 ID는 전역 유일하게 발급하고 회차와 실행을 일대일로 연결한다. 설계 M3의 세 테이블과 제어 세대 및 호출별 전송 상태를 저장한다. 빈 DB는 생성·재시작·재조회, 기존 DB는 마이그레이션 후 기존 실행 보존과 일반 큐 불변을 별도로 검증한다.
- [x] 2.4 internal/storage/service_store.go와 internal/storage/service_worker.go에서 제출 권한 재확인 후 UTC 회차 예약과 실행 생성을 원자적으로 처리한다. 동시 제출·시간대만 다른 동일 시각·응답 유실 재접수는 하나의 실행 ID와 202, JSON 키 순서 변경도 동일 ID, 지문 변경 또는 다른 회차에서 두 키 중 하나만 재사용해도 409, 새 키의 다음 회차는 새 ID인지 검사한다. 중간 실패 시 고아 회차가 없어야 한다.
- [x] 2.5 cmd/conductor/service_http.go에서 상태·이벤트·취소에도 제출자 범위를 적용한다. 다른 조직의 ID로 조회하거나 취소할 수 없고 이벤트 수신으로 서비스 실행을 만들 수 없는지 확인한다.
- [x] 2.6 cmd/conductor/service_runtime.go에서 전용 mTLS 게이트웨이 인증서의 신뢰 체인·유효기간·클라이언트 용도와 SAN을 검증하고 운영자 매핑으로 제출자 하나를 결정한다. 외부 신원 헤더를 제거한다. 미신뢰·만료 인증서는 TLS 단계에서 차단하고 매핑 누락·모호성은 HTTP 401로 거절한다.
- [x] 2.7 internal/executions/service_binding.go에 운영자가 관리하는 로컬 등록 스냅샷 조회 어댑터를 구현한다. 고정된 신뢰 키로 Ed25519 JWS 서명·만료·공유 최고 세대 대비 역행 및 동일 세대 본문 변경 여부를 검증하고 완전한 스냅샷만 원자적으로 교체한다. 파일 접근 실패·변조·만료·갱신 실패 시 이전 캐시로 허용하지 않는다. 철회·다른 계정 참조는 접수와 대기 중 실행 모두 차단한다.
- [x] 2.8 cmd/conductor/main.go에서 인증서 매핑·등록 조회·서비스 DB·인가 서버·전달 서버를 시작 시 연결하고 cmd/conductor/service_runtime.go에서 준비 상태를 갱신한다. 초기화 또는 갱신 실패 시 서비스 경로만 준비 불가로 표시하고 접수 503, 신규 배정·전송 0건을 확인한다. 정상 갱신 후에만 설정 모드로 복귀한다.
- [x] 2.9 cmd/conductor/service_http.go에서 조직·workspace·제출자·서비스 계정·schedule_id·scheduled_at·binding_ref·binding_revision·함수 콘텐츠 해시·연결 버전·handler·handler_version·operation·input·명시적 deadline_at·재시도 정책을 지문에 포함한다. 시각은 UTC 소수점 9자리 고정 RFC3339로 통일하고 RFC 8785 정규화 바이트의 SHA-256을 회차와 함께 저장한다. 동치 시각·키 순서는 같은 지문, 각 필드의 의미 변경은 다른 지문인지 검증한다.

## 3. 실행권과 재인가

- [x] 3.1 internal/executions/service_worker.go와 internal/storage/service_worker.go의 전용 타입으로 일반·외부 워커에서 서비스 실행권 획득 자체를 분리한다. 내부 서비스 워커만 서비스 DB의 service 전용 ClaimNext를 사용한다. 외부 폴링과 일반·구버전 워커는 일반 큐만 사용한다. 같은 서비스 큐에 대한 경쟁 시험에서 워커 이름을 위조한 외부·미지원 소비자의 실행권 발급은 0건이고 일반 큐는 계속 처리되는지 확인한다.
- [x] 3.2 internal/executions/service_worker.go에서 기존 delegated_check.go의 혼합 금지를 유지한 채 별도 시도 검사를 연결한다. 최초·재시도마다 등록을 확인한 뒤 함수 시작 직전에만 클라이언트 A로 인가 서버에 불변 함수 버전의 실행 권한을 한 번 질의하고 대기 중 철회 시 함수·전달·공급자 호출이 모두 0건인지 검사한다.
- [x] 3.3 internal/executions/service_authorization.go에서 명시적 거부와 일시 장애를 구분한다. 거부·잘못된 응답은 허용하지 않고 시간 초과 후에는 기한과 시도 예산 안에서만 새 판정을 받는지 시험한다.
- [x] 3.4 internal/storage/service_recovery.go와 internal/executions/service_worker.go에서 세대가 바뀌면 이전 시도의 추가 전송과 결과 확정을 막는다. 두 워커의 인계 경쟁에서 선행 쓰기가 없는 경우에만 새 워커가 재판정 후 진행하는지 검증한다.

## 4. 호출 단위 자격증명 사용

- [x] 4.1 internal/connectors/service_credentials.go에서 등록된 작업과 실제 메서드·경로·본문·계정의 일치 여부를 검사한다. 미등록 raw 요청, 쓰기로 변조한 조회, 목적지 변경, 인증 헤더 주입, 리다이렉트로 우회할 수 없는지 시험한다.
- [x] 4.2 internal/executions/service_worker.go와 internal/handlers/starlark.go에서 connector.invoke@2와 connector.call을 동일한 호스트 검사에 연결한다. 고정 토큰 경로와 미지원 실행기를 차단하고 한 시도에서 정상 N회 호출 시 실행 판정 `batch-check` 1회(항목 1개), 직접 전달 요청 N회인지 검증한다.
- [x] 4.3 internal/connectors/service_credentials.go에서 호출마다 등록 범위·취소 상태를 확인한 뒤 연결 사용을 요청한다. 두 번째 호출 전 등록 철회 또는 취소 시 추가 전달 요청 0건, 전달 서버의 연결 사용 거절 시 해당 외부 호출 0건인지 확인한다.
- [x] 4.4 internal/connectors/service_credentials.go에서 전달 완료 후와 전송 직전에 운영 모드·취소·기한·세대·등록 상태·토큰 유효기간을 검사한다. 대기 중 취소된 응답은 폐기하고 만료된 토큰으로 전송하지 않는지 검증한다.
- [x] 4.5 internal/connectors/service_credentials.go에서 인증 상태를 호출별로 격리하고 응답 필드를 제한한다. 동일 워커에서 두 계정을 연속 실행해 쿠키·인증 헤더·토큰 캐시 공유가 없고 반사된 비밀이 함수로 전달되지 않는지 시험한다.

## 5. 복구와 감사

- [x] 5.1 internal/storage/service_store.go와 internal/storage/service_worker.go에서 유효한 실행권·현재 세대·실행 가능 상태를 조건으로 호출별 쓰기 의도를 전송 전에 커밋한다. 같은 세대의 확정 응답만 성공으로 전이하고 불확실한 결과는 보류한다. internal/storage/service_recovery.go의 Recover는 자동 재배정 전에 전송 기록을 잠그고 미확정 의도는 결과 불명 보류로 전환하며 성공한 쓰기도 재배정에서 제외한다. 의도 기록 직후 중단과 공급자 수신 후 응답 유실 모두 인계 워커가 결과 불명으로 보류하고 재전송하지 않는지 확인한다.
- [x] 5.2 internal/executions/service_worker.go에서 선행 쓰기가 있는 함수의 자동 재시도를 제한한다. 쓰기 성공 후 조회 실패·실행권 만료 시 후임 워커의 쓰기 재전송은 0건이고 순수 조회 장애는 재인가 후 복구되는지 검증한다.
- [x] 5.3 internal/storage/service_store.go와 internal/storage/service_worker.go와 cmd/conductor/service_execution_test.go에서 상태와 감사 기록의 원자성을 검증한다. 회차·시도·세대·호출·판정·실패 단계가 연결되며 합성 비밀이 큐, 저장소, 로그, 추적, 이벤트 및 콜백에 없는지 확인한다.

## 6. 실제 연동과 운영 전환

- [x] 6.1 docs/service-execution.md에 운영자 서명 스냅샷의 발행·갱신 주기와 철회 반영 한계, 신뢰 키 교체, 게이트웨이 인증서와 제출자 매핑, 실행 판정 대상 증명, 연결 소비자·연결 검증 및 철회 계약을 구현 근거와 함께 기록한다. 미확정 항목이 있으면 해당 경로를 비활성 상태로 유지한다.
- [x] 6.2 internal/executions/service_grant.go와 internal/connectors/service_goauthy.go에 대상별 client_credentials 발급, 기존 batch-check와 OAuth credential 전달 어댑터를 연결한다. 잘못된 aud·sub·조직·동의 참조는 차단한다.
- [x] 6.3 cmd/conductor/service_execution_test.go의 TestScheduledEndToEnd와 TestScheduledLive에서 사용자 세션 없이 서비스 계정과 승인된 연결로 connector.invoke와 Starlark의 조회 성공을 확인한다. 기존 사용자 토큰 교환과 전용 delegationId 모드는 별도 회귀 시험으로 검증한다.
- [x] 6.4 docs/service-execution.md에 전용 라우팅·큐 격리·읽기 한정 도입·중단 절차를 작성한다. 신규 접수와 배정 중단 후 잔여 회차가 구버전으로 넘어가지 않는지 시험하고, 결과 불명 대조 절차를 검증하기 전까지 쓰기는 비활성화한다.
- [x] 6.5 cmd/conductor/service_runtime.go의 접수, internal/storage/service_recovery.go의 실행권 발급, internal/connectors/service_credentials.go의 호스트 전송 직전에 같은 모드 정책을 강제한다. off는 전면 차단, read_only는 등록상 읽기만 허용, enabled는 대조 절차가 검증된 쓰기까지 허용한다. draining은 신규 접수·배정·전송을 막고 internal/executions/service_worker.go에서 진행 중 시도를 취소하며 잔여 회차를 격리한다. cmd/conductor/service_execution_test.go에서 모드별 세 지점과 전달 대기 중 전환을 시험하고 취소 후 추가 전송 0건, 재시작 후 격리·의도·감사 기록 보존을 확인한다.

## 7. 직접 판정 검증 (6.1과 병행)

- [x] 7.1 internal/executions/service_binding.go에서 A와 B의 클라이언트 및 계정 식별자와 연결 버전을 고정한다. client ID와 같거나 다른 실제 sub, 조직 간 B 혼용, 이전 버전 재사용을 검증한다.
- [x] 7.2 internal/executions/service_grant.go에서 함수 provider의 PEP 키와 조직 헤더, 활성 서비스 계정의 조직 소속·역할에 따른 판정 결과를 검증한다. 두 action 형식(`function.execute`, `{providerId}.function.execute`)에서 `results` 단일 항목 누락·거부·장애 시 진행하지 않는다.
- [x] 7.3 internal/connectors/service_goauthy.go에서 비표준 고정 scope `goauthy.connections.use`로 발급받은 B 토큰으로 등록된 `grant_id`의 `credential` 경로에 직접 요청한다. 대상·범위 오류, 다른 소비자, 워크로드 사용 동의 부재, 만료·철회 및 갱신 불허 시 외부 업무 요청 0건을 확인한다.
- [x] 7.4 cmd/conductor/service_execution_test.go에서 B의 인가 서버 등록 없이 정상 조회를 시험한다. 인가 서버 요청에는 A의 불변 함수 버전 실행 권한만 있고 업무 작업·연결 참조·B가 없으며 자격증명 전달 요청에는 A와 PEP 키가 없는지 검증한다.
- [x] 7.5 docs/service-execution.md에 A의 역할과 B의 소유자 동의 설정, 바인딩 중지와 개별 철회 순서, 전달 완료 후 회수 한계를 기록한다. 격리 시험 전 운영은 off다.
- [x] 7.6 cmd/conductor/service_execution_test.go에서 A의 역할 철회, B의 발급 거부, 실행 판정·전달 경로 장애를 각각 시험한다. 첫 조회 중 A의 역할을 철회하면 같은 시도는 재판정 없이 두 번째 조회를 수행하고, 조회 실패 후 재시도는 새 판정 1회로 거부되는지 확인한다. 거부된 시도의 함수 시작·B 토큰 발급·전달 요청·공급자 호출은 모두 0건이어야 한다. internal/executions/service_revocation_test.go에서는 전달 대역이 502 다음에 401을 반환하면 재시도 후 delivery_denied로 종료하는지 확인한다.
- [x] 7.7 internal/connectors/service_goauthy.go와 cmd/conductor/service_execution_test.go에서 미지원 방식, 전달 거부, 전달 후 공급자 거부를 구분한다. 서비스 토큰으로 상태 조회·수동 갱신·프록시·API 키 전달을 시도하지 않는지 검증한다.
