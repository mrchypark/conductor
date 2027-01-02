# Kiri: Conductor / Rhiza Core v0.57.1 Embedded NoPVC

## LiveBlueGreen (#667)

### Operator v0.1.12 — 2027-01-02, isolated Kiri

These synthetic tests switch image digests using a config label and the
same application layers. They do not test a binary or schema migration.

**Passed.** Core v0.57.1, operator/init and chart 0.1.12, linux/arm64
Conductor S3 manifest `sha256:09a88a381f7981280e9786d589a618072c7de1e6da6177bf56cab06c581dac2a`.
Green reused the same application layers with a new config label and digest.
The Service kept its UID and ClusterIP. A client interval overlapped drain, the
slowest POST took 7.815 s including kubectl, and a direct POST to Blue
after cutover returned 200. Each Green voter verified 24 distinct results
and exactly one requested, started and succeeded event per execution.

Blue had `status.retired`. Green initially had no history at cutover, then
recorded exactly one planned recovery from `3d163a1d-eae0-4ad2-a9cd-ec4556cdeb73`
to `36db6ecd-bc7d-4d2b-b4c1-9526632eee8a`. The operation ID matched Blue's
transition, the anchor matched Green's authority evidence, and the UTC
completion time was valid. Both generations were 0. Wait for that record;
a successful Service update alone is not completion.

Separate Chaos Mesh runs passed in fresh namespaces. After one voter
loss a survivor accepted a new execution and the replacement read all
three results. After two losses with replacement blocked for 61 s, DR
switched to `5ab1b499-d443-4672-9739-562ce82ea014`. The restored Service
accepted a POST (202). The old survivor rejected a direct POST (503);
all three restored voters returned 404 for that execution and read the
positive control. This tests minority isolation, not two live quorums.

### Historical verification — operator v0.1.11 (chart 0.1.11)

**Blocked on operator v0.1.11.** Do not enable planned live upgrades on
this pair. The 2027-01-02 isolated Kiri run used the official chart CRD,
Core v0.57.1, operator/init v0.1.11 and the linux/arm64 S3 image
`sha256:90db6697d6c81b181d72973807208db288646f4139179def5933b008d7c2e183`.
Service identity stayed stable as its selector switched to a new cluster
UID. Blue had `status.retired`. A POST overlapped drain; the slowest POST
took 11.551 s including kubectl. A direct POST to the original Blue Pod
also returned 200 after cutover. All three Green voters returned all 26
execution results with one requested, started and succeeded event each.
However, the successor recorded **zero** recovery entries and the operator
repeatedly reported `guarded successor lacks matching Service cutover evidence
(requestID or reservation mismatch)`. This is a failed transition, not a
successful upgrade. Do not fabricate the missing history or retry writes.

**Separate recovery controls passed** on that released pair and S3 image
in fresh namespaces on the same isolated K3s API. With one voter removed
by Chaos Mesh, a survivor accepted a POST (202) and its replacement read
all three results. With two removed and replacements blocked for 61 s,
automatic DR switched to cluster `1f133c88-9443-45bc-b1bc-cc1515e3b763`.
The Service accepted a POST (202). The original surviving Pod rejected a
direct write (503); all three recovered voters returned 404 for that ID
and still read the positive control. This covers a minority survivor, not
two independently functioning quorums.

### Live verification requirements

Run `KIRI_CHECK=live` separately from HA and DR with Core v0.57.1 and
operator/init v0.1.12 (chart 0.1.12). Require matching Service cutover
evidence and a recorded successor recovery in addition to the HTTP and
per-voter checks.

The live script sends a fresh random `X-Conductor-Handoff-Probe` for
each synthetic execution. Only a matching successful response qualifies.
On one Blue Pod the receipt timestamp must fall after successful drain
and before a successful handoff starts. Logs contain a hash of the probe,
not its value, request data or credentials. Client timings include exec
overhead and are not used as server timestamps.

Set `CONDUCTOR_LIVE_HANDOFF=true` on the embedded managed listener. No separate
gateway or handoff ConfigMap is needed. The handler waits up to 90 s, with
32 pending requests and a 5 MiB body limit per request. Keep admin POSTs
to `/recovery/drain`, `/recovery/drain-abort` and `/recovery/handoff` off
public ingress. The live test Role requires `get` and `create` on `secrets`
only in a dedicated, temporary namespace for that run. Bind the Role there;
never grant these permissions cluster-wide or in a shared namespace. Only
the operator and managed runtime should have the admin credential. Use synthetic
traffic only: HTTP drain does not stop workers, callbacks or scheduled jobs
from producing external effects.

### Historical candidate evidence — 2027-01-02

This linux/arm64 run used Go module revision `5198fa16`, not the released
profile. The baseline was Core v0.57.0 / operator v0.1.10 (no live handoff).
The test registry served the matching operator/init manifest
`sha256:dc49734f1e558c37f095ab4a09333cbdc9748594baf27c71376f515628e56cb5`
and Conductor S3 manifest
`sha256:eeb4193619b0ded2c5954fe27a99b9fdef1ac807bdb020d5ab20871f8bf0ac14`.
Green used the same layers with a distinct image config label and digest.
This tests handoff, not a binary or schema migration.

* HA: Chaos Mesh removed one voter. A surviving voter accepted a new
  execution and its replacement read all three expected results.
* DR: two voters were removed, with replacement blocked for 61 s. The
  restored Service accepted a new execution (202); the surviving old Pod
  rejected a direct write (503). All three restored voters returned 404
  for that ID and read the positive control. This is not a split-quorum test.
* Across the full DR script, cluster-wide RhizaCluster GETs were 1,647
  in 205 s vs. 1,673 in 199 s for the released baseline. K3s CPU time
  was 59.9 vs. 58.4 seconds. Single runs do not establish a speedup.

**Kiri continuous traffic: failed final check.** One POST returned 200 after
14.799 s (client elapsed time including `kubectl`); a direct POST to the
original Blue Pod also returned 200 after cutover. Each of the three Green
voters verified all 12 execution IDs and their events. The successor still
had zero `recoveryHistory` entries:
`guarded successor lacks matching Service cutover evidence (requestID or reservation mismatch)`.

## Released HA/DR profile

Use a fresh, isolated namespace only. The operator v0.1.12 linux/arm64 and amd64 OCI index
is pinned in runtime.json at
`sha256:11547e5aff369a4e54197bc2c2f8711a0a1d5ffda95cee4aeb92b84614dba60e`. Operator and init share
that digest. The immutable runtime Secret pins top-level `WriterImage` to
the exact Conductor OCI digest. No SQLSecret, SQL proxy or second listener.

Use the Core v0.57.1 Go module and the v1alpha2 RhizaCluster CRD from
operator chart 0.1.12 (appVersion v0.1.12, chart manifest
`sha256:db2cf450706888ee05343b18a9ee097432a76f245017acfead1557bb19ce0eef`).
`kiri-ha.sh` runs its own operator Pod; it does not install the chart or CRD.
Inspect the releases without contacting a cluster:

```sh
docker buildx imagetools inspect ghcr.io/mrchypark/rhiza-operator:v0.1.12
helm show chart oci://ghcr.io/mrchypark/charts/rhiza-operator --version 0.1.12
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
No existing resource is updated. Both ha-isolated and dr create temporary
cluster RBAC to read Chaos Mesh remote cluster metadata. Pod mutation is
restricted to the selected voters in the trial namespace.
The local Kiri node must support loopback NodePort pulls. The script uses
Buildx builder `kiri-build`, kubectl context `kiri`, curl with AWS SigV4,
jq, openssl, tar and shasum. An optional first argument is a trusted,
single-platform linux/arm64 OCI tar from BuildKit without attestations.

```sh
KIRI_CHECK=baseline scripts/kiri-ha.sh
KIRI_CHECK=ha scripts/kiri-ha.sh
KIRI_CHECK=ha-isolated scripts/kiri-ha.sh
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
  **ha-isolated** uses a dedicated Chaos Mesh controller for the same test.
- **dr** verifies `automaticRecovery: "A"` guard arming on the independent
  conductor Service (`rhiza.mrchypark.dev/embedded-guard-armed`), then triggers
  quorum loss via Chaos Mesh pod-kill on two named voters. A temporary
  namespace Pod quota blocks replacements until the recovery CR exists and
  the two voters have been absent for the configured failure grace interval
  (60 seconds). This is a hold time, not a check of when the operator
  first created the target. The quota is
  then removed to allow target scheduling. The test checks injection records and
  loss of readiness on the live survivor, then checks the same Service UID switches to a
  new cluster UID at generation zero. It checks ready EndpointSlice members,
  reads and submits via the Service from the registry Pod, then checks
  restored and fresh results on three target voters. It requires the same
  surviving old container before and after a rejected POST. The separate
  scripts/kiri-dr.sh and dr/ fixtures remain reference-host SQL experiments.

Exit 0 means the selected checks passed, 1 (or another tool error) is failure,
2 denotes unavailable capability or incomplete recovery evidence. On exit
the script stops its own forwards, deletes its namespace and checks absence.
Cleanup uses UID preconditions and bounded retries. An unknown create
result is not authority to delete by label. If the API remains down or a
UID cannot be confirmed, check the reported namespace and labeled resources
after recovery. Use a trusted local cluster: the test assumes other admins
are not concurrently replacing its resources. Run
`sh scripts/test-kiri-cleanup.sh` for the offline cleanup checks.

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

## Kiri verification — 2027-01-01 KST

Conductor v0.12.1-s3, linux/arm64 manifest
`sha256:70da17901e6eb97a942eea915ba08d724bddad797d04c3d6ee9aa2bf9711acc7`,
Core v0.57.0, operator v0.1.10. One 3-vCPU Kiri node, existing shared
v1alpha2 CRD (not upgraded to the chart's newer schema). Test-only CPU
requests accommodate six voters during recovery; these are not production
sizing recommendations.

- HA passed in `conductor-proof-2265b1fe4916`: sync 200 and queued 202,
  three readers, 78 archive objects, one successful Chaos Mesh injection,
  survivor accepted recovered 202, three ready again. Replacement 8bp5j
  returned all three successful markers. This is voter loss, not node loss.
- DR incomplete. Image substitution triggered the writer identity check.
  With two named pod-kills and a temporary Pod quota, the surviving voter
  returned 503 on readiness. In `conductor-proof-2d50d6fb303d` the operator
  created a new recovery target, the quota was released after 61 seconds,
  and target logs showed checkpoint recovery. No guarded Service cutover
  was established before the timeout. A separate retry lost contact with
  the chaos controller. The script now removes the one-shot experiment
  before releasing the quota. Do not infer recovered application data or
  stale writer fencing from target creation alone.
- K3s also restarted during Kine compaction with a transaction commit
  error, including outside fault injection. The local control-plane CPU
  weight was adjusted at runtime; it does not survive a K3s restart.

### Kiri resize follow-up (2027-01-02 KST)

The same node retained its UID after the VM changed to 6 vCPU / 8 GiB.
K3s v1.37.1-k3s1 still exited twice during Kine compaction (00:26 and
00:42 KST, transaction commit failure). After restart, five consecutive
compactions completed with a temporary K3s CPU weight of 500. The weight
was reset to 100. Metrics availability varied under load. This is not
evidence of a durable control-plane fix.

- In `conductor-proof-5d223ddf107c`, two Chaos Mesh pod kills and a
  61-second quota hold led to automatic Service cutover to target
  `94f27483-c424-4e65-8155-84b8c914c5f0`. Three target readers verified
  both pre-fault markers and the post-restore write (202). The old voter
  returned 400, not the required storage 503. The 404 check did not run.
  The probe now uses a fixed short marker and reports unexpected errors.
  In `conductor-proof-961c78f3a524` cutover timed out before that probe.
  **DR fencing remains unverified.**
- The resized HA runs hit startup and registry timeouts before injection.
  The earlier single-voter result is not a pass for this configuration.

### CPU contention investigation (2027-01-02 KST)

Before starting Conductor, a 21-second sample on the shared Kiri API
counted 1,064 RhizaCluster GETs out of 1,244 requests. K3s consumed
52.5 CPU-seconds; the six-core node reported 84–87% utilization.
These counters identify the resource, not the callers. On the Mac,
11:27:43–11:28:08, vm_stat recorded 287,833 pages swapped in and
285,496 out (16 KiB pages). The guest alone cannot show host swapping.

Shared run `conductor-proof-a6380280f961` confirmed two injected losses,
but the operator lost its lease and no cutover was proven. Kine exited
during compaction. The isolated run `conductor-proof-2d36e865acbe` got
three ready voters, but did not prove injection under host pressure.
Neither run establishes stale-writer rejection.

To isolate API traffic on Kiri, use an ephemeral privileged K3s container
with its own kubeconfig. This does not isolate CPU or RAM. Only `dr` and
`ha-isolated` copy Chaos Mesh schemas from shared Kiri (not CR instances)
and seed Chaos Mesh images. `live` requires neither the Chaos Mesh API
nor its images. Helm and yq v4
extract the RhizaCluster CRD from the pinned OCI chart into the private
cluster. Optional cache source: kiri-k8s.
Run only one test at a time on a host with spare capacity.

```sh
KIRI_CACHE_CONTAINER=kiri-k8s KIRI_CHECK=ha-isolated scripts/kiri-proof-cluster.sh /path/to/image.tar
KIRI_CACHE_CONTAINER=kiri-k8s KIRI_CHECK=dr scripts/kiri-proof-cluster.sh /path/to/image.tar
KIRI_CACHE_CONTAINER=kiri-k8s KIRI_CHECK=live scripts/kiri-proof-cluster.sh /path/to/image.tar
```

### Successful shared Kiri retest (2027-01-02, 12:05–12:10 KST)

This supersedes the incomplete embedded HA/DR attempts above for the local
build only. Single 6-vCPU / 8-GiB Kiri node, Core v0.57.0, operator/init
v0.1.10, existing shared CRDs, Floci S3, Chaos Mesh. After removal of four
old test namespaces the idle RhizaCluster GET counter was unchanged for
16 seconds. This is an aggregate observation, not per-caller attribution.
K3s restarted again during the build window; its restart count stayed at
13 across both final runs. The Kine failure is not a proven permanent fix.

The v0.12.1-s3 baseline in `conductor-proof-cd853dd9dbdf` returned HTTP 400
with `QuePaxa quorum unavailable` for the old voter. The local build maps
that storage error to 503, preserving commit-unknown precedence. Both
final runs used the linux/arm64 manifest
`sha256:534b13e3a5b4db8e3ccd5b102a8749c455c17f6333ab12042a2cbf2c68c51728`.

- DR (`conductor-proof-04899e18d10a`, exit 0): two named Pod kills,
  original survivor live but not ready, 61-second quota hold. The original
  Service switched automatically to generation 0 of cluster
  `920db3f6-4aa4-4149-8a51-0966c183d3f4`. Three restored readers returned
  both old markers and a new successful marker following a 202. A direct
  POST to the unchanged old container returned 503 `storage unavailable`.
  All three new readers returned 404 `execution not found` for that ID and
  still returned the new successful marker. This establishes rejection at
  the application boundary after inducing quorum loss, not the quorum
  state at the time of the POST, fencing of a separate
  surviving quorum or proof of a particular internal rejection stage.
- HA (`conductor-proof-5ab58240aa53`, exit 0): one successful Pod kill,
  survivor accepted 202, replacement gs94t → fnfcx, three ready and all
  three markers present on the replacement. This tests voter, not node loss.
- Both namespaces, temporary cluster RBAC and PodChaos were gone afterward.
  API ready, metrics available, node CPU 192m (3%) at 12:10:10 KST.

The follow-up DR run in `conductor-proof-73d2f69c3a35` (same local image,
target `310b8be0-d4f8-4656-a717-f122ab529271`) also verified ready
EndpointSlice membership and the in-cluster HTTP Service read and POST
(202). The old Pod UID and container ID matched before and after its
503; three target readers returned 404 for that ID and the positive
control still succeeded. UID-conditional cleanup completed.
