# Verify Conductor on Kubernetes with embedded storage and no PVCs

Send application traffic to the stable `conductor` Service, not to a voter.
Conductor runs the HTTP server and embedded storage in each of three Pods.
Use the Service to submit and read executions; use individual Pods to verify
replication and diagnose failures. A ready Pod is not necessarily the leader.

| Goal | Run with `scripts/kiri-ha.sh` | What must change |
| --- | --- | --- |
| Check the deployment | `KIRI_CHECK=baseline` | Nothing; verify writes, reads and archive objects. |
| HA: lose one voter | `ha` or `ha-isolated` | One Pod UID changes; the surviving majority continues serving. |
| DR: lose quorum | `dr` | The same Service moves to a new cluster UID after two voter losses. |
| Planned HTTP handoff | `live` | The Service switches from healthy Blue to Green under synthetic traffic. |
| Recover on empty storage | No mode | Follow the [fresh-disk test contract](../../docs/fresh-disk-recovery.md). |

These are disposable verification templates, not a directory to apply to
a running installation. For a separate SQL server and a restarted Conductor
client, use the [reference-host procedure](dr/README.md) instead.

## Configure the embedded deployment

1. Use Rhiza Core v0.57.1 with the v1alpha2 RhizaCluster CRD from operator
   chart 0.1.13 and operator/init v0.1.13. The harness starts its own
   namespace-scoped operator; it does **not** install the chart or CRDs.
2. Leave `IMAGE_REF` in both the [workload template](cluster.yaml) and
   the top-level `WriterImage` in the [runtime profile](runtime.json).
   The test harness fills both with the same image reference. For an
   independent deployment, pin both fields to the same Conductor image
   digest before creating the immutable runtime Secret.
   Use the profile's `InitImage` digest for both operator and init. Keep
   operator-injected identity and `RHIZA_GENERATION_GUARD` intact. This
   profile needs no SQL Secret, proxy or second HTTP listener.
3. Keep the independent Service and `automaticRecovery: "A"` together.
   The `before-ack-v1` guard uses the object archive. The test profile sets
   a 60 s failure grace period, a 600 s cooldown and one recovery per day.
   These are policy settings, not recovery time guarantees. For persistent
   operation, provision storage and credentials independently of the
   workload. The test bucket disappears with the namespace.
4. Allow both service accounts to perform SelfSubjectAccessReview. The
   operator creates successor clusters and anchor ConfigMaps. The managed
   host needs namespace-wide cluster/status access for generated names.
   Restrict Service edits: they can trigger irreversible source sealing.
5. Use `/readyz` for readiness. Restrict `GET /recovery/probe` on port 8080
   to the operator. Keep admin credentials with the operator and runtime,
   and protect Pod traffic: the admin bearer crosses HTTP. The templates
   do not provide network isolation.

## Reproduce a check

Run from the repository root. First verify that kubectl context `kiri`
points to a dedicated test cluster with Linux arm64 nodes, loopback
NodePort image pulls and capacity for both three-voter generations.
Use Docker Buildx builder `kiri-build`, kubectl, jq, openssl, tar, shasum
and curl with AWS SigV4 support. Allow namespace creation and deletion.
HA and DR require Chaos Mesh CRDs. Use `ha` with an existing controller;
`ha-isolated` and `dr` create a dedicated controller and temporary cluster
RBAC to read Chaos Mesh RemoteCluster metadata.

Static checks only:

```sh
go test -mod=readonly -tags s3 ./deploy/kiri
for f in scripts/kiri*.sh; do sh -n "$f" || exit 1; done
shellcheck scripts/kiri*.sh
sh scripts/test-kiri-cleanup.sh
sh scripts/test-kiri-live-retirement.sh
```

Start with the baseline, then choose the scenario. Each command creates a
new namespace, registry, admin credential and isolated Floci S3 bucket.
Use synthetic data only. To reuse a trusted build, append the path to a
single-platform linux/arm64 BuildKit OCI tar without attestations to the
command. Otherwise the harness builds the current source with the S3 tag.

```sh
KIRI_CHECK=baseline scripts/kiri-ha.sh
KIRI_CHECK=ha scripts/kiri-ha.sh
KIRI_CHECK=ha-isolated scripts/kiri-ha.sh
KIRI_CHECK=dr scripts/kiri-ha.sh
KIRI_CHECK=live scripts/kiri-ha.sh
```

Every mode checks image identity, worker identity, probes and application
initialization. Expect synchronous HTTP 200 and queued 202, then successful
echo results on all three voters and objects in the bucket. A 202 alone
only confirms acceptance.

### HA and automatic DR

- **HA:** Chaos Mesh must kill one named voter within the 60 s injection
  window. Verify a new write on a survivor, return to 3/3 Ready and both
  old and new results on the replacement. This is Pod loss, not node loss.
- **DR:** Check the Service's `rhiza.mrchypark.dev/embedded-guard-armed`
  annotation before killing two named voters. A temporary Pod quota holds
  replacements until a recovery resource exists and both voters have been
  absent for the grace interval. Release the quota and check that the old
  survivor is live but unready. Require the original Service UID, a new
  cluster UID at generation zero and ready EndpointSlices for the target.
  Read and submit through the Service. Verify old and new results on all
  three target voters. A direct POST to the unchanged old container must
  return 503; all three targets must return 404 for that ID while still
  reading the successful control. This tests a minority survivor, not two
  live quorums or independent recovery from an archive alone.

## LiveBlueGreen

To run live verification without changing the shared cluster, use the
[isolated Kiri harness](../../scripts/kiri-proof-cluster.sh) with the OCI
archive described above. It needs Helm, Mike Farah's yq v4 and the pinned K3s image already
present in Docker context `kiri`. It starts a privileged, disposable K3s
container, verifies the private API's `kube-system` UID and installs the
RhizaCluster CRD from the pinned chart there. Live needs no Chaos Mesh.

```sh
KIRI_CHECK=live scripts/kiri-proof-cluster.sh ./image.tar
```

Enable `CONDUCTOR_LIVE_HANDOFF=true` on the managed listener. Keep
`/recovery/drain`, `/recovery/drain-abort` and `/recovery/handoff` off
public ingress. The handler waits up to 90 s with at most 32 pending
requests and 5 MiB per body. HTTP drain does not stop workers, callbacks
or scheduled jobs. Isolate their external effects before testing.

Only live mode sets `spec.provisionalRetentionSeconds: 90` on the rendered
Blue cluster. This is a test-only retention period, not the HTTP timeout.
In the temporary namespace, the operator needs two additional grants:
Secret `get` and `create`, and `delete` restricted by `resourceNames` to the
verified Blue Deployment and its PodDisruptionBudget (PDB), never Green.

The harness runs [the handoff script](../../scripts/kiri-live.sh)
after baseline; do not run that helper by itself. The script checks Blue's
UID and current image, then sets `rhiza.mrchypark.dev/upgrade-strategy` to
`LiveBlueGreen` and replaces the image in one patch. Green changes the
image config label and digest but reuses the application layers. This
tests routing and handoff, not binary or schema compatibility.

Require all five checks before declaring completion:

1. Match a successful POST to its random `X-Conductor-Handoff-Probe` hash.
   On the same Blue Pod, server receipt must follow successful drain and
   precede the start of successful handoff. Client elapsed time includes
   kubectl overhead and cannot establish that ordering.
2. Verify stable Service UID and ClusterIP, Green-only ready endpoints
   and a successful direct POST to Blue after cutover.
3. Wait for Blue's `status.retired` and exactly one planned Green
   `status.recoveryHistory` entry. Match both UIDs, Blue's operation ID,
   Green's authority anchor and a valid UTC completion timestamp. A
   selector change can precede this record; it is not completion.
4. Verify the RhizaCluster → Deployment → PDB controller ownership chain
   by UID. Blue's original pair must still exist at retirement and during
   a complete read between 85 and 90 seconds after retirement. Keep host
   and cluster clocks synchronized. A missed window fails the check; this
   is sampled evidence, not a continuous watch. Allow less than two seconds
   of forward clock skew for the cleanup timestamp. Require
   `deploymentCleaned: true`, `cleanedAt` at least 90 s after `retiredAt`,
   and actual absence of both Blue objects from the unfiltered namespace
   list. Green must retain its Deployment, PDB and three verified voter
   UIDs, with 3/3 replicas Ready and the Service still routing to Green.
5. After cleanup, include the initial sync and queued IDs. Read every result and exactly one requested, started and
   succeeded event per execution on each Green voter. Repeat the endpoint
   and voter identity checks after these reads.

## Interpret the result and clean up

Exit 0 covers only the selected scenario. Exit 2 indicates unavailable
capability or incomplete evidence; other nonzero results are failures.
Require actual Chaos Mesh injection evidence, not just an accepted CR.
Do not substitute manual Pod deletion. If a write's outcome is uncertain,
check its execution ID and external effects before considering a retry.

The harness stops its forwards and removes its experiment, quota, temporary
RBAC and namespace as applicable. Check cleanup output. If the API was
unavailable, reconcile remaining resources against recorded UIDs after
recovery. A matching label alone does not establish ownership.
