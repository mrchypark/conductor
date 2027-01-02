#!/bin/sh
# KIRI_CHECK=dr|ha-isolated [KIRI_CACHE_CONTAINER=<shared K3s Docker ID>] scripts/kiri-proof-cluster.sh image.tar
set -eu
umask 077
cd "$(dirname "$0")/.."
fail() { echo "kiri-proof: $*" >&2; exit 1; }
case ${KIRI_CHECK:-} in dr|ha-isolated) ;; *) fail 'set KIRI_CHECK=dr or ha-isolated' ;; esac
[ "$#" = 1 ] && [ -f "$1" ] && [ -r "$1" ] || fail 'expected one readable OCI archive (relative to repo root or absolute)'
image=rancher/k3s:v1.37.1-k3s1
dk() { docker --context kiri "$@"; }
owner=$(openssl rand -hex 12)
name=conductor-proof-$owner
label=conductor.proof.owner
tmp=$(mktemp -d /tmp/conductor-proof.XXXXXXXX)
cleanup() {
    rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    # Also find a container created just before an interrupted docker create returned.
    ids=$(dk ps -aq --no-trunc --filter "label=$label=$owner") || rc=1
    for id in $ids; do
        if [ "$(dk inspect --type container -f '{{.Name}}' "$id")" = "/$name" ]; then
            if [ "$rc" != 0 ]; then
                dk inspect -f "{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}" "$id" || :
                dk logs --tail 80 "$id" 2>&1 | grep -E "level=fatal|panic:" |cut -c1-130 || :
            fi
            dk rm -fv "$id" >/dev/null || rc=1
        else
            echo "unexpected owner label on $id; refusing removal" >&2
            rc=1
        fi
    done
    left=$(dk ps -aq --filter "label=$label=$owner") || rc=1
    [ -z "$left" ] || { echo "cleanup incomplete: $name" >&2; rc=1; }
    find "$tmp" -depth -delete || rc=1
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Only GET schema/discovery endpoints with the inherited kubeconfig. The
# namespace-scoped Chaos Mesh manager starts watches for all its controllers.
shared_schema() { kubectl --context kiri --request-timeout=20s get --raw "$1"; }
shared_schema /apis/chaos-mesh.org/v1alpha1 >"$tmp/discovery"
jq -er '[.resources[].name | select(test("^[a-z][a-z0-9]*$"))] | unique |
    select(index("podchaos") and index("remoteclusters")) | .[] + ".chaos-mesh.org"' \
    "$tmp/discovery" >"$tmp/names"
echo rhizaclusters.rhiza.mrchypark.dev >>"$tmp/names"
while IFS= read -r crd; do
    shared_schema "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/$crd" >"$tmp/raw"
    # Never copy status, annotations, ownership, CA bundles or webhook targets.
    jq -e --arg name "$crd" 'select(.metadata.name==$name and
        (.spec.conversion.strategy // "None")=="None") |
        {apiVersion:"apiextensions.k8s.io/v1",kind:"CustomResourceDefinition",
         metadata:{name:$name},spec:(.spec | del(.conversion))}' "$tmp/raw" >"$tmp/$crd.json" ||
        fail "unexpected CRD or external conversion required: $crd"
done <"$tmp/names"

export KUBECONFIG="$tmp/config"
unset KUBERNETES_MASTER KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT
echo "starting isolated API"
cid=$(dk create --pull=never --privileged --cpu-shares=1536 -e GOMAXPROCS=2 --name "$name" --label "$label=$owner" \
    -p 127.0.0.1::6443 "$image" server --disable=traefik,servicelb,metrics-server,local-storage)
[ "$(dk inspect --type container -f '{{index .Config.Labels "conductor.proof.owner"}}' "$cid")" = "$owner" ] ||
    fail 'container ownership mismatch'
dk start "$cid" >/dev/null
addr=$(dk port "$cid" 6443/tcp)
printf '%s\n' "$addr" | grep -Eq '^127\.0\.0\.1:[0-9]+$' || fail 'unexpected API mapping'
inside() { dk exec "$cid" "$@"; }
proof() { kubectl --kubeconfig "$KUBECONFIG" --context kiri --request-timeout=60s "$@"; }
tries=0
until inside kubectl --request-timeout=3s get --raw=/readyz >/dev/null 2>&1; do
    tries=$((tries+1))
    [ "$tries" -lt 90 ] || fail 'private API not ready'
    sleep 2
done
echo "checking cluster identity"
dk exec "$cid" cat /etc/rancher/k3s/k3s.yaml >"$tmp/node"
kubectl --kubeconfig "$tmp/node" config view --raw -o json >"$tmp/node.json"
jq -e --arg url "https://$addr" '
    select((.clusters|length)==1 and (.contexts|length)==1 and
        .clusters[0].cluster["certificate-authority-data"] != null) |
    .clusters[0].cluster.server=$url | .contexts[0].name="kiri" | ."current-context"="kiri"
' "$tmp/node.json" >"$KUBECONFIG"
echo "verifying UID"
uid=$(inside kubectl get ns kube-system -o jsonpath='{.metadata.uid}')
[ -n "$uid" ] && [ "$(proof get ns kube-system -o jsonpath='{.metadata.uid}')" = "$uid" ] ||
    fail 'private cluster identity mismatch'

# Conductor itself is pushed by kiri-ha.sh. Seed only its pinned dependencies.
cache=${KIRI_CACHE_CONTAINER:-}
if [ -n "$cache" ]; then
    cache=$(dk inspect --type container -f '{{.Id}}' -- "$cache")
    [ "$cache" != "$cid" ] && [ "$(dk inspect -f '{{.Config.Image}}' "$cache")" = "$image" ] ||
        fail 'expected a separate Kiri K3s cache container'
fi
seed() {
    ref=$1
    echo "seeding $ref"
    if [ -n "$cache" ] &&
        dk exec "$cache" ctr -n k8s.io images export --platform linux/arm64 --skip-manifest-json - "$ref" >"$tmp/cache.tar" &&
        dk exec -i "$cid" ctr -n k8s.io images import --platform linux/arm64 --digests - <"$tmp/cache.tar" &&
        inside crictl inspecti "$ref" >/dev/null; then
        echo "cache: $ref"
    else
        echo "private pull: $ref"
        inside crictl --timeout=180s pull "$ref" >/dev/null || fail "cannot pull $ref"
    fi
}
jq -er '.InitImage' deploy/kiri/runtime.json >"$tmp/images"
awk '$1=="image:" {print $2}' deploy/kiri/registry.yaml deploy/kiri/floci.yaml deploy/kiri/chaos.yaml >>"$tmp/images"
while IFS= read -r ref; do
    case $ref in
        registry@*) ref=docker.io/library/$ref ;;
        floci/*) ref=docker.io/$ref ;;
    esac
    case $ref in *@sha256:*) seed "$ref" ;; *) fail 'unpinned dependency' ;; esac
done <"$tmp/images"

# ctr can give multi-platform indexes an unqualified import-* alias.
# CRI looks up the fully qualified alias when checking checkpoint images.
inside ctr -n k8s.io images ls -q >"$tmp/refs"
while IFS= read -r ref; do
    case $ref in
        import-*@sha256:*) inside ctr -n k8s.io images tag "$ref" "docker.io/library/$ref" ;;
    esac
done <"$tmp/refs"

while IFS= read -r crd; do
    proof create -f "$tmp/$crd.json"
done <"$tmp/names"
for i in $(seq 1 60); do
    if proof get crd -o json |jq -e --rawfile list "$tmp/names" '[.items[] | select(any(.status.conditions[]?; .type=="Established" and .status=="True")) | .metadata.name] as $ready | ($list | split("\n") | map(select(length>0))) - $ready == []' >/dev/null; then break; fi
    [ "$i" -lt 60 ] || fail "CRDs not established"
    sleep 2
done
proof wait --for=condition=Ready --timeout=120s nodes --all
scripts/kiri-ha.sh "$1"
