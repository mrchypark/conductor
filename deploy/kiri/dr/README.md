# Conductor 원격 SQL 참조 호스트의 복원과 HA 검증

Conductor가 별도 Rhiza SQL 서버를 사용하는 경우에만 이 절차를 쓴다.
기본 시험은 정상인 원본에서 **Conductor를 정지하고 수동 복원을 요청한 뒤**
새 대상에 다시 연결한다. 운영 중인 클러스터에 적용하는 스크립트가 아니다.

Conductor 안에서 Rhiza를 실행한다면 [내장형 HA와 과반 상실 후 자동 DR](../README.md)
또는 [계획 전환](../README.md#livebluegreen)을 사용한다. 여기서 검증하는
SQL 서버 교체는 무중단 HTTP 전환이나 [빈 디스크 복구](../../../docs/fresh-disk-recovery.md)를
입증하지 않는다.

## 연결 설정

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
원격 설정이 없으면 내장형으로 동작한다. reference-host 요청 제한은 1 MiB다.
쓰기 응답 유실·503·불완전한 영수증은 성공도 확정 실패도 아니다. 자동 재제출하거나
대상이 특정되지 않은 `/recover-pending`을 호출하지 않는다. 원래 실행 ID로 상태와
외부 효과를 대조한다. 이 경로는 기존 embedded 데이터를 옮기는 마이그레이션이 아니다.

## 시험 준비와 실행

Rhiza Core v0.57.1과 오퍼레이터 차트 0.1.13의 v1alpha2 RhizaCluster CRD를
사용한다. 오퍼레이터와 참조 호스트의 init·writer는 모두
[런타임 설정](../runtime.json)의 `InitImage` 다이제스트(v0.1.13)를 쓴다.
스크립트는 변경할 수 없는 Secret `sql-client`를 먼저 만들고 해당 UID와
토큰 바이트의 SHA-256을 `GuardOnly.SQLSecret`에 고정한다.

전용 시험 클러스터를 가리키는 kubectl 컨텍스트 `kiri`, ARM64 노드,
레지스트리 NodePort 접근과 네임스페이스 생성·삭제 권한이 필요하다.
Go 1.27.5, Docker Buildx 빌더 `kiri-build`, kubectl, jq, openssl, tar,
shasum, AWS SigV4 지원 curl을 준비한다. 저장소 루트에서 목적에 맞는
명령 하나를 실행한다. 기본값은 현재 소스 빌드다. 이미 빌드했다면 명령
끝에 신뢰하는 linux/arm64 단일 이미지 OCI tar 경로를 추가한다.

```sh
KIRI_CHECK=dr scripts/kiri-dr.sh
KIRI_CHECK=ha-isolated scripts/kiri-dr.sh
KIRI_CHECK=ha-dr-isolated scripts/kiri-dr.sh
```

각 명령은 새 시험 환경을 만든다. 종료 시 포트포워딩을 중단하고 생성 당시
UID와 일치하는 시험 자원만 정리한다. 삭제가 확인되지 않으면 해당 자원의
UID와 잔여 상태를 확인한다. 종료 코드 2는 복구를 확인하지 못한 결과다.

## 정상 원본에서 수동 복원 (`dr`)

1. 임의의 전용 네임스페이스에 고정 버전 Floci, 레지스트리, 오퍼레이터,
   immutable 프로필과 3개 SQL voter를 만든다. 테스트 버킷은 해당 Floci에만 있다.
2. Service의 모든 준비된 엔드포인트가 원본과 일치하는지 검사하고, 그중 하나에
   루프백 터널을 연결한다. Conductor HTTP로 `payload.echo`를 제출한 뒤
   `exec_before`의 성공 상태와 출력을 확인한다.
3. Conductor를 정지하고 시험용 `rhiza-sql` Service의
   `rhiza.mrchypark.dev/recover-source-uid` 주석에 원본 UID를 지정한다.
   GuardOnly가 원본을 봉인하고 **다른 UID의 generation 0**에 복원한다.
   기존 UID에서 generation 번호가 증가하는 방식이 아니다.
4. 원래 Service UID와 새 대상 선택자, transition, 앵커, fork tip, 대상 voter
   3개를 확인한다. 살아 있는 원본 voter 각각에 직접 보낸 쓰기는 HTTP 503과
   `durability_unavailable`로 거부되어야 한다.
5. 새 대상에 새 터널과 Conductor Pod를 띄운다. 기존 실행의 전체 JSON을 비교하고
   `exec_after`를 새로 실행한 뒤 두 결과를 확인한다. 터널은 특정 Pod에 고정되므로
   이 검증은 앱 재시작을 포함하며 무중단 전환을 입증하지 않는다.

## 단일 SQL voter 교체 (`ha-isolated`)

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

## voter 하나를 잃은 뒤 수동 복원 (`ha-dr-isolated`)

`KIRI_CHECK=ha-dr-isolated scripts/kiri-dr.sh`는 별도 격리 실행이다. 같은 방법으로
Pod 하나를 종료하고 생존자를 통해 두 번째 실행을 저장한 뒤, 원본 voter 두 개만
Ready인지 확인한다. Conductor를 정지하고 그 두 voter가 여전히 Ready인 상태에서
원본 Service에 `rhiza.mrchypark.dev/recover-source-uid` 주석만 설정한다.
약 90초 안에 전환이 없으면 Service 선택자, 요청 UID, 클러스터와 transition 및
오퍼레이터 로그를 출력하고 2로 종료한다. 전환되면 새 3/3, 두 원본의 쓰기 차단,
기존 두 실행의 전체 JSON과 신규 실행을 검증한다.

**판정 한계:** 생존자에서 쓰기가 성공하거나 복원 주석이 붙어도 교체나 복원이
완료된 것은 아니다. 교체는 새 voter에서 기존 결과를 읽어 확인하고, 복원은
새 클러스터로의 Service 전환과 원본 쓰기 차단까지 확인한다. writer 명단이나
상태를 임의로 바꿔 검사를 우회하지 않는다.
