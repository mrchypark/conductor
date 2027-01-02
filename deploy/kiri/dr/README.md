# Conductor DR 검증 — Rhiza Core v0.57.1 · operator v0.1.12 GuardOnly

[LiveBlueGreen](../README.md#livebluegreen-667)은 HA·DR과 별도로 검증한다.
이전 후보 `5198fa16`의 합성 시험은 후속 클러스터의 `recoveryHistory`가 0건이라 실패했다.
이는 정식 조합의 시험 결과가 아니다.

오퍼레이터와 참조 호스트의 init·writer는 모두 상위 `runtime.json`의 InitImage 다이제스트를 사용한다. 오퍼레이터 차트 0.1.12의 RhizaCluster CRD가 필요하다. 아래 v0.35.0 시험 기록은 당시 결과이며 현 버전의 실행 증거가 아니다.
참조 호스트는 immutable Secret `sql-client`를 먼저 만들고 UID와 token 바이트의 SHA-256을 GuardOnly.SQLSecret에 고정한다.

저장소 루트에서 `scripts/kiri-dr.sh`를 실행한다. 기존 embedded HA 스크립트와
별개다. Kiri 컨텍스트에 v1alpha2 RhizaCluster CRD, ARM64 노드, 로컬 레지스트리
NodePort 접근, 네임스페이스 생성·삭제 권한이 필요하다. 로컬에서는 Go 1.27.5,
기존 `kiri-build` BuildKit 빌더, kubectl, jq, openssl, tar, shasum, AWS SigV4
지원 curl을 사용한다. 기본값은 현재 소스 빌드다. 선택 인수는 본인이 신뢰하는
linux/arm64 단일 이미지 OCI tar 경로다.

## 검증 범위

1. 임의의 전용 네임스페이스에 고정 버전 Floci, 레지스트리, 오퍼레이터,
   immutable 프로필과 3개 SQL voter를 만든다. 테스트 버킷은 해당 Floci에만 있다.
2. Service의 모든 준비된 엔드포인트가 원본과 일치하는지 검사하고, 그중 하나에
   루프백 터널을 연결한다. Conductor HTTP로 `payload.echo`를 제출한 뒤
   `exec_before`의 성공 상태와 출력을 확인한다.
3. 테스트 앱을 종료하고 이 실행에서 생성한 Service에만 수동 복원 주석을 붙인다.
   GuardOnly가 원본을 봉인하고 **다른 UID의 generation 0**에 복원한다.
   기존 UID에서 generation 번호가 증가하는 방식이 아니다.
4. 원래 Service UID와 새 대상 선택자, transition, 앵커, fork tip, 대상 voter
   3개를 확인한다. 살아 있는 원본 voter 각각에 직접 보낸 쓰기는 HTTP 503과
   `durability_unavailable`로 거부되어야 한다.
5. 새 대상에 새 터널과 Conductor Pod를 띄운다. 기존 실행의 전체 JSON을 비교하고
   `exec_after`를 새로 실행한 뒤 두 결과를 확인한다. 터널은 특정 Pod에 고정되므로
   이 검증은 앱 재시작을 포함하며 무중단 전환을 입증하지 않는다.
6. 포트포워딩을 종료하고, 생성 당시 UID와 일치하는 테스트 네임스페이스만 삭제한 뒤
   부재를 확인한다. 기존 클러스터와 외부 오브젝트 스토리지는 사용하지 않는다.

## 선택형 원격 SQL 설정

- `CONDUCTOR_RHIZA_SQL_URL`: 신뢰하는 HTTPS origin. 시스템 CA와 호스트 이름을
  검증한다. 운영에서는 reference-host 앞의 신뢰된 TLS 종단이 필요하다.
- `CONDUCTOR_RHIZA_SQL_TOKEN`: private API 관리자 bearer. 비밀 저장소에서 주입하고
  앱 접근과 네트워크를 제한한다. reference-host는 이 토큰에 SQL 전용 권한을
  구분하지 않는다. 리다이렉트와 환경 프록시는 사용하지 않는다.
- `CONDUCTOR_RHIZA_SQL_TEST_LOOPBACK_HTTP=true`: 테스트 전용. 숫자 루프백 IP와
  `kiri-dr-test-` 접두사의 폐기용 토큰에만 HTTP를 허용한다. 스크립트가 실행마다
  새로운 256비트 난수를 사용한다. SQL 클라이언트는 Pod 내부 127.0.0.1만 호출하고
  kubectl이 Kubernetes API TLS 터널로 전달한다. 터널 전용 서비스 계정은 한 voter의
  get/portforward만 가능하다. 앱에는 Kubernetes 토큰을 마운트하지 않는다.
  테스트용 scratch 이미지는 시스템 CA를 포함하지 않으므로 운영에 사용하지 않는다.

원격 변수 일부만 설정하거나 embedded 관리형 식별자와 함께 설정하면 기동에 실패한다.
원격 설정이 없으면 기존 모드로 동작한다. reference-host 요청 제한은 1 MiB다.
쓰기 응답 유실·503·불완전한 영수증은 성공도 확정 실패도 아니다. 자동 재제출하거나
대상이 특정되지 않은 `/recover-pending`을 호출하지 않는다. 원래 실행 ID로 상태와
외부 효과를 대조한다. 이 경로는 기존 embedded 데이터를 옮기는 마이그레이션이 아니다.

[Rhiza v0.41.0 공식 GuardOnly 계약](https://github.com/mrchypark/rhiza/blob/v0.41.0/docs/guarded-before-ack-recovery.md)

## 선택형 HA 검증

`KIRI_CHECK=ha-isolated scripts/kiri-dr.sh`는 같은 GuardOnly 프로필을 새로
만들되 DR 주석을 붙이지 않고 Pod 교체만 검증한다. 기본 DR 실행과 독립적이다.
기존 Chaos Mesh CRD와 임시 ClusterRole/Binding 생성·삭제 권한이 필요하다.
`deploy/kiri/chaos.yaml`과 `pod-kill.yaml`을 공유하되, 별도 네임스페이스에
전용 컨트롤러를 띄우고 Pod 삭제 권한을 선택된 SQL Pod 하나로 제한한다.
클러스터 범위 권한은 RemoteCluster 읽기(get/list/watch)뿐이다.

- 원본 실행을 생성하고, 첫 Conductor 터널이 붙은 SQL Pod **이외의** voter 하나를
  한 번만 종료한다. 60초 내 삭제, PodChaos의 대상·주입 횟수와 Apply 성공을
  확인하고 실험을 삭제한 뒤 같은 UID의 Recovered 이벤트를 확인한다. 교체는 Deployment와 Rhiza에 맡긴다.
- 생존자에서 기존 실행 조회 및 새 실행을 확인한다. 약 120초 동안 3/3 Ready 복귀를
  기다리고 원래 명단에서 피해 Pod만 새 UID의 Pod로 교체됐는지 검사한다.
- 두 번째 Conductor 터널을 새 Pod에 지정해 기존 실행 전체 JSON과 생존자에서 만든
  결과를 확인한다. 새 Pod를 통해 생성한 결과도 기존 터널에서 다시 읽는다.
- 종료 시 생성 당시 UID를 확인하고 실험, ClusterRoleBinding, ClusterRole,
  네임스페이스를 정리한다. 원본 UID가 바뀌는 DR이나 리더 선출을 검사하지 않는다.

**한계:** 각 터널은 한 Pod에 고정된다. 선택한 연결 대상 자체의 장애 시 자동 재연결,
모든 시점의 무중단 처리, 임의의 다중 장애를 입증하지 않는다. 이 실험의 대상은
reference-host SQL voter이며 embedded 서버의 복구를 대신 검증하지 않는다.

### v0.35.0에서 기대할 수 있는 범위

GuardOnly에서는 생존 과반의 처리와 유실 voter의 자동 교체를 구분해야 한다.
[reference-host의 기동 조건](https://github.com/mrchypark/rhiza/blob/v0.35.0/cmd/rhiza-ha-init/serve.go#L70-L75)은
세대 보호가 켜진 경우 `RunReplacementLoop`를 시작하지 않는다.
[writer 명단 검증](https://github.com/mrchypark/rhiza/blob/v0.35.0/pkg/operator/guard_writers.go#L119-L130)은
초기 명단에 없는 새 Pod UID를 거부한다. Kubernetes가 Pod를 재생성한 사실만으로는
DB voter 교체에 성공한 것이 아니다. 3/3 미복귀 시 스크립트는 생존자에서 두 실행을
다시 조회하고 **종료 코드 2**로 끝난다. 권한 또는 초기화 상태를 수동 변경하지 않는다.

### Pod 유실 직후 공식 수동 복원 요청

`KIRI_CHECK=ha-dr-isolated scripts/kiri-dr.sh`는 별도 격리 실행이다. 같은 방법으로
Pod 하나를 종료하고 생존자를 통해 두 번째 실행을 저장한 뒤, 원본 voter 두 개만
Ready인지 확인한다. Conductor를 정지하고 그 두 voter가 여전히 Ready인 상태에서
원본 Service에 `rhiza.mrchypark.dev/recover-source-uid` 주석만 설정한다.
약 90초 안에 전환이 없으면 Service 선택자, 요청 UID, 클러스터와 transition 및
오퍼레이터 로그를 출력하고 2로 종료한다. 전환되면 새 3/3, 두 원본의 쓰기 차단,
기존 두 실행의 전체 JSON과 신규 실행을 검증한다.

[GuardOnly 컨트롤러](https://github.com/mrchypark/rhiza/blob/v0.35.0/pkg/operator/guard_controller.go#L187-L214)는
수동 요청을 판별하기 **전에** 원본 writer 명단을 검사한다. Pod가 유실되거나
새 UID로 재생성되면 이 검사를 통과하지 못한다. 수동 요청은 장애 감지 대기만
생략하며, 상태 변경이나 원본 명단 재작성으로 검사를 우회하지 않는다.

### Kiri 검증 기록 (2026-12-14, Rhiza v0.35.0)

동일한 Conductor 이미지 `sha256:1e4181b37bde62397e5b8791c156d93c13b6e0e68828acf5d81280fd663d6e55`를 사용했다.

| 모드 / 격리 네임스페이스 접미사 | 관측 |
| --- | --- |
| `ha-isolated` / `ecebe7c1d308` | 11:56:57 UTC PodKill 1회. 두 생존자 각각의 선형화 조회에서 `exec_before`와 장애 후 제출한 `exec_survivor`가 모두 succeeded, 출력 일치. 120초 뒤에도 새 Pod는 Init:1/2. 종료 2. |
| `ha-dr-isolated` / `9d8a2d8e4f1b` | 12:00:01 UTC PodKill 1회. 두 HTTP 실행 모두 200. 2/3에서 원본 UID `5afc3c78-54e3-4fc9-a086-079df8824500`에 대한 공식 복원 주석 확인. 90초 이상 `unknown or replaced writer`, transition null, 원본 외 CR 없음, Service 전환 없음, 2/3 유지. 종료 2. |

두 실험 모두 장애 주입과 종료는 확인했지만 **3/3 복구에는 실패했다**.
정상 원본 3개가 살아 있는 상태에서의 계획된 GuardOnly 복원 성공과 구분한다.
