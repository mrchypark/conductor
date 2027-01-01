# Kiri: Conductor / Rhiza Core v0.57.0 Embedded NoPVC

Use a fresh, isolated namespace only. The operator v0.1.8 linux/arm64 and amd64 OCI index
is pinned in runtime.json at
`sha256:0925789631914b6eb31e2230c8fc27026bf34d0bdf28edaa0385de3811c687db`. Operator and init share
that digest. The immutable runtime Secret pins top-level `WriterImage` to
the exact Conductor OCI digest. No SQLSecret, SQL proxy or second listener.

Use the Core v0.57.0 Go module and the v1alpha2 RhizaCluster CRD from
operator chart 0.1.8 (appVersion v0.1.8, chart manifest
`sha256:6bb20fafde0f0ec8ddb17b0843eda6d64c786df6bf4c409378592a958d30cff2`).
The script runs its own operator Pod; it does not install the chart or CRD.
Inspect the releases without contacting a cluster:

```sh
docker buildx imagetools inspect ghcr.io/mrchypark/rhiza-operator:v0.1.8
helm show chart oci://ghcr.io/mrchypark/charts/rhiza-operator --version 0.1.8
```

Static checks do not establish live HA or DR; historical results below retain their original versions.

Conductor must use managedruntime.OpenFromEnvironment and wrap its own
HTTP handler with managedruntime.GuardProbeHandler. The operator probes
GET /recovery/probe on the app HTTP port (8080); readiness stays /readyz.
Do not override operator-injected identity or RHIZA_GENERATION_GUARD.
Restrict probe access to the operator and protect Pod traffic: the admin
bearer travels over HTTP. These templates do not provide network isolation.
Use a dedicated test environment with SelfSubjectAccessReview available
to both accounts. The operator can create replacement clusters and anchor
ConfigMaps; the managed host needs namespace-wide cluster/status access
for generated target names. Service edit access can trigger irreversible
source sealing. Automatic recovery is A (`before-ack-v1` quorum-loss guard).

Static checks (no cluster or image required):

```sh
go test -mod=readonly -tags s3 ./deploy/kiri
for f in scripts/kiri*.sh; do sh -n "$f" || exit 1; done
shellcheck scripts/kiri*.sh
```

Run from the Conductor root. Each command owns a new disposable namespace.
No existing resource is updated. Only the explicit ha-isolated mode creates temporary cluster RBAC.
The local Kiri node must support loopback NodePort pulls. The script uses
Buildx builder `kiri-build`, kubectl context `kiri`, curl with AWS SigV4,
jq, openssl, tar and shasum. An optional first argument is a trusted,
single-platform linux/arm64 OCI tar from BuildKit without attestations.

```sh
KIRI_CHECK=baseline scripts/kiri-ha.sh
KIRI_CHECK=ha scripts/kiri-ha.sh
KIRI_CHECK=dr scripts/kiri-ha.sh
```

These are templates, not a directory to apply. The script uploads Conductor
to a temporary registry, provisions a private test bucket on digest-pinned
Floci, generates an admin token and starts a namespace-only operator.
Floci and registry contents disappear with the namespace. Do not use real
credentials. This is not a cloud-provider contract suite or a durable backup.

- **baseline** checks the deployed image digest, worker identity injection,
  HTTP probes, synchronous 200 and queued 202. It reads both successful echo
  results on all three pods, validates application initialization and checks
  that S3 objects exist. Readiness is not a leader signal.
- **ha** additionally requests a single Chaos Mesh pod-kill on one named
  voter, with a 60-second injection deadline. It requires injection evidence,
  verifies a survivor, then checks old and new writes on the replacement.
  No kubectl deletion fallback. This tests one replica, not a node failure.
- **dr** verifies `automaticRecovery: "A"` guard arming on the independent
  conductor Service (`rhiza.mrchypark.dev/embedded-guard-armed`), then triggers
  quorum-loss auto-recovery and checks that the same Service UID switches to a
  new cluster UID at generation zero, verifies restored and fresh results on
  three target voters, and confirms stale writers are rejected. The separate
  scripts/kiri-dr.sh and dr/ fixtures remain reference-host SQL experiments.

Exit 0 means the selected checks passed, 1 (or another tool error) is failure,
2 denotes unavailable capability or incomplete recovery evidence. On exit
the script stops its own forwards, deletes its namespace and checks absence.

## Embedded GuardOnly verification — 2026-12-17 KST

Single Kiri node, Linux arm64, Rhiza v0.41.0. Application manifest
`sha256:f46a16e6b17e839835d7ddcb1a59f4238e66b39b1e188dfbd86dbf79163ec39d`.
Both tests used disposable namespaces. The operator needs namespace-local
`create` on `serviceaccounts/token` restricted to `rhiza-managed-host` for
target authorization. This is not cluster-wide impersonation.

- **Planned DR passed** (`KIRI_CHECK=dr`). The same Service switched to a
  different cluster UID, generation zero. All three targets returned both
  pre-cutover markers and a fresh queued result. All three original writers
  returned HTTP 503 for distinct writes; none appeared on the target.
  This was a healthy-source cutover, not recovery after loss of a voter.
- **HA blocked** (`KIRI_CHECK=ha-isolated`). Chaos Mesh confirmed a single
  PodKill. A survivor returned both markers and completed a fresh queued
  write. The replacement stopped at the bootstrap gate; the operator reported
  `unknown or replaced writer`. Do not change the writer roster or bypass
  generation protection to make the check pass. Require 3/3 readiness and
  all three markers on the replacement before releasing.

## Kiri evidence — 2026-12-14 KST

Single node, linux/arm64. Go 1.27.5, Rhiza module and operator v0.35.0.
The tested Conductor image used the concurrent synchronous-claim fix in
the working tree (not a clean Git revision), cross-built with CGO disabled
and packaged with local Buildx. Manifest digest:
`sha256:cdf77f6c60bf0236164b2feb08304dca33f1de5808dccf114487a75d35418ce3`.

| Namespace suffix | Observed result |
| --- | --- |
| `0d09a4f999ef` | Baseline exit 0. 3/3 Ready, no restarts. Worker fieldRef and digest checked. POST 200 / 202. All three readers: `exec_sync` and `exec_queued` succeeded with matching markers. Application init Consumed. Floci listed 152 keys. |
| `543e02ffd82b` | PodChaos `conductor-once` accepted, status null, victim `rhiza-0825d423f9e8ab10a329-g0-5bdb68f6c6-27rh2` remained Ready for the 60 s observation. No injection or failover proved. |
| `2c6aec81967e` | Isolated Chaos Mesh v2.8.0 controller probe logged namespace-scoped mode, but list of cluster-scoped remoteclusters.chaos-mesh.org was forbidden. No cluster grants added. |
| `754d4b81ab41` | First accepted recovery UID `e21681dc-b147-44d3-bbc3-d8c89ab73621`, no status or generation change during the one-minute probe. |

The terminating controller probe was still marked Ready during the PodChaos
attempt. The script now excludes terminating pods from controller detection.
A Ready controller alone does not count as injection evidence.

### Final embedded recovery probe

`conductor-proof-bd3679bd2d45`: both original execution markers succeeded
on all three pods. Request UID `0d8b0a35-105d-4da8-a43e-dfee86acc16c`
targeted cluster UID `f6b6ad51-eb4e-41a8-ac43-f0a91b5d78eb`. After the
180-second observation, status was null, no Job appeared, generation stayed
0 → 0 and the original g0 Deployment was 3/3. Exit 2, **not restored**.
Do not extrapolate a reference-host fork result to embedded Conductor.

### Isolated PodKill retry — passed

`KIRI_CHECK=ha-isolated` is an explicit opt-in for a run authorized to
create temporary cluster RBAC. It starts a namespace-scoped Chaos Mesh
v2.8.0 controller without a daemon. The only ClusterRole rule is get/list/watch
on remoteclusters.chaos-mesh.org. Its same-named binding names only the
test ServiceAccount. A namespaced Role restricts pod deletion to the one
selected pod. The default modes do not grant this access.

- Namespace and temporary ClusterRole/Binding: `conductor-proof-9d912da2862a`.
  Rebuilt Conductor image `sha256:d3a31ce076a8823bce3d6ec2af2f6670d5239a4d3b3ccf8c8c9f623c09d8f692`.
- At 2026-12-14T11:41:17Z Chaos Mesh reported Apply Succeeded, injectedCount 1,
  for `rhiza-2aabb4a716bd590fc58c-g0-f58c9f578-6k6mj`. The controller also
  recorded Recover Succeeded, recoveredCount 1.
- A survivor returned both pre-fault markers and accepted a new asynchronous
  request (202) that succeeded. Deployment restored 3/3. Replacement
  `rhiza-2aabb4a716bd590fc58c-g0-f58c9f578-lbtn2` returned succeeded with
  matching outputs for exec_sync, exec_queued and exec_recovered.
- Run exited 0. ClusterRoleBinding, ClusterRole and namespace absent on
  recheck. This is a one-voter replacement, not a generation restore.

### HA revalidation after execution error handling — 2026-12-14 KST

Go 1.27.5, Rhiza v0.35.0, linux/arm64, local Buildx `kiri-build`.
The source was the working tree over `c27c42e`, not the unchanged commit.
The checksums of non-test cmd/internal inputs, Dockerfile, LICENSE, go.mod
and go.sum matched before and after the cross-build.
OCI manifest: `sha256:43f8ae336bfd396fd2a8f8300640db3e3e110c38487fc7da8d9724460f2f7898`.

- Local checks passed: TestExecutionCommitUnknownIsNotRetryable,
  TestExecutionUnknownHTTP (sync, batch and both completion cases),
  TestWorkerlessInlineExpiry, ShellCheck and sh syntax.
- `conductor-proof-7cfeb89fa62b`: reached 3/3; the first attempt failed
  with curl exit 22. The specific HTTP status was not retained.
- `conductor-proof-93497c999f3e`: same image, 3/3 Ready, digest and worker
  injection checked. Sync 200, queued 202, both markers succeeded on all
  readers. At 11:51:28 UTC Chaos Mesh applied and recovered one pod-kill on
  `rhiza-7d8204da86882ff3827e-g0-69898798fb-5qhxs`. A survivor read both
  original markers, accepted exec_recovered (202) and returned succeeded.
  Replacement `zmrxn` restarted with `MANAGED_INITIAL_AUTHORITY_FAILURE
  leaf=pending_closed` and `initial admission has pending control or closed
  repair`. Both survivors also became unready (503 / probe timeout).
  **Failed:** 240 s Deployment wait timed out, 0/3 Ready and five restarts
  on the replacement. At 11:55:30Z the config 2 read-index log still showed
  two peer dial failures and callback delivery reported quorum unavailable.

**Failure analysis.** Checkpoint recovery was logged before schema inspection
failed. The surviving runtimes logged `replace:*fmt.wrapError` at 11:51:35Z
and `closed-learner-add:*fmt.wrapError` at 11:51:40–42Z. Replacement startup
treated the admission refusal as fatal, repeatedly terminating the runtime
during repair. Survivors logged `admission_read_index`, `node_admission`
and `QuePaxa quorum unavailable`. The available logs do not identify the
underlying wrapped replacement error. A successful Chaos Mesh Recover event
means injection cleanup, not that the database or the application recovered.

### Rebuild with bounded startup admission checks — two isolated passes

Final OCI manifest:
`sha256:084283b520260872c15ece92711cdbf4717b5a989791b63d37c2a9c03cd09eed`.
Working-tree inputs matched across the rebuild. The server change in
`internal/persistence/db.go` handles the specific v0.35.0 pending-control
or closed-repair refusal only during StartupQuery. It repeats local readiness
and the linearizable read within the startup deadline (90 s by default),
without replaying a write, forcing membership changes or accepting traffic
before readiness. Local startup, deadline, non-submission retry, original
request recovery and readiness tests passed.

- `conductor-proof-33ce8f8cbc5d`: 11:53:43Z, Chaos Mesh Apply/Recover
  succeeded once on `rhiza-d6a12b22e93a4a80f5cd-g0-5b9f48d74b-66vjr`.
  Replacement `g6fgl` logged `pending_closed` repeatedly at 11:53:50Z,
  then listened on :8080 in the same second without restarting. Observed
  3/3 Ready. The survivor accepted a new asynchronous write (202), and
  the replacement returned the matching sync, queued and recovered markers.
- `conductor-proof-8a37d2798c1d`: fresh namespace, identical manifest.
  At 11:54:21Z Apply/Recover succeeded once on
  `rhiza-40a9a5842eb1c043004d-g0-6c7b558f-8xw74`. Replacement `5r427`
  encountered the same refusal at 11:54:28–29Z, began listening at 11:54:29Z
  and reached Ready without restart. All three pods were Ready. Both
  pre-fault markers and the new write were readable on the replacement.

In both runs the script verified the deployed digest and worker fieldRef,
HTTP 200 sync, 202 queued and 202 post-fault, then checked succeeded
status and payload equality. These are separate observations of recovery
after one named pod kill. They do not establish continuous availability,
node failure tolerance, or resolution of every underlying repair error.

Both bounded-check runs exited 0. The pre-fix failure remains a failed
run, not a pass on retry. All four namespace names and their corresponding
ClusterRoleBinding and ClusterRole names were independently checked absent
on kiri. No matching port-forward remained; local staging directories and
OCI archives were removed.
