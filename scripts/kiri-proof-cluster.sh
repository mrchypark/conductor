#!/bin/sh
# KIRI_CHECK=dr|ha-isolated|live [KIRI_CACHE_CONTAINER=<shared K3s Docker ID>] scripts/kiri-proof-cluster.sh image.tar
set -eu
umask 077
cd "$(dirname "$0")/.."
fail() { echo "kiri-proof: $*" >&2; exit 1; }
case ${KIRI_CHECK:-} in dr|ha-isolated|live) ;; *) fail 'set KIRI_CHECK=dr, ha-isolated or live' ;; esac
[ "$#" = 1 ] && [ -f "$1" ] && [ -r "$1" ] || fail 'expected one readable OCI archive (relative to repo root or absolute)'
# rancher/k3s:v1.37.1-k3s1
image=rancher/k3s@sha256:ca7f37d993d82ef0dcdcfecb2e0e2618ea541dbaffc620c8cedebe01a82acd0d
dk() { docker --context kiri "$@"; }
valid_id() {
    case $1 in *[!0-9a-f]*) return 1 ;; esac
    [ "${#1}" = 64 ]
}
image_id=$(dk image inspect -f '{{.Id}}' "$image") || fail "missing local image: $image"
if [ "${image_id#sha256:}" = "$image_id" ] || ! valid_id "${image_id#sha256:}"; then
    fail 'invalid K3s image ID'
fi
owner=$(openssl rand -hex 12)
name=conductor-proof-$owner
label=conductor.proof.owner
create_attempted=false
cid=
owned() {
    identity=$(dk inspect --type container -f '{{.Id}} {{.Name}} {{index .Config.Labels "conductor.proof.owner"}}' -- "$1") &&
        [ "$identity" = "$1 /$name $owner" ]
}
remove_owned() {
    owned "$1" || { echo "cannot verify ownership of $1; refusing removal" >&2; return 1; }
    if [ "$rc" != 0 ]; then
        dk inspect -f "{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}" "$1" || :
        dk logs --tail 80 "$1" 2>&1 | grep -E "level=fatal|panic:" | cut -c1-130 || :
    fi
    dk rm -fv "$1" >/dev/null
}
cleanup_container() {
    if [ -z "$cid" ]; then
        # A lost create reply can precede visibility in the daemon. Never retry create.
        for attempt in 1 2 3 4 5; do
            if cid=$(dk ps -aq --no-trunc --filter "label=$label=$owner" --filter "name=^/$name$") &&
                valid_id "$cid"; then
                echo "recovered create ID: $cid" >&2
                break
            fi
            cid=
            [ "$attempt" = 5 ] || sleep 1
        done
        [ -n "$cid" ] || return 1
    fi
    remove_owned "$cid" || return 1
    left=$(dk ps -aq --no-trunc --filter "label=$label=$owner") && [ -z "$left" ]
}
tmp=$(mktemp -d /tmp/conductor-proof.XXXXXXXX)
cleanup() {
    rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [ "$create_attempted" = true ] && ! cleanup_container; then
        echo "cleanup unverified: name=$name $label=$owner id=${cid:-unknown}" >&2
        rc=1
    fi
    find "$tmp" -depth -delete || rc=1
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Only GET schema/discovery endpoints with the inherited kubeconfig.
shared_schema() { kubectl --context kiri --request-timeout=20s get --raw "$1"; }
if [ "$KIRI_CHECK" != live ]; then
    # The namespace-scoped Chaos Mesh manager watches all its controllers.
    shared_schema /apis/chaos-mesh.org/v1alpha1 >"$tmp/discovery"
    jq -er '[.resources[].name | select(test("^[a-z][a-z0-9]*$"))] | unique |
        select(index("podchaos") and index("remoteclusters")) | .[] + ".chaos-mesh.org"' \
        "$tmp/discovery" >"$tmp/names"
fi
# Pin the rhiza-operator 0.1.12 OCI manifest, not the shared cluster's schema.
chart=oci://ghcr.io/mrchypark/charts/rhiza-operator@sha256:db2cf450706888ee05343b18a9ee097432a76f245017acfead1557bb19ce0eef
valid_id "${chart##*@sha256:}" || fail 'invalid Rhiza chart digest'
helm show crds "$chart" >"$tmp/chart.yaml" || fail 'cannot read pinned Rhiza chart'
rhiza_crd=rhizaclusters.rhiza.mrchypark.dev
echo "$rhiza_crd" >>"$tmp/names"
while IFS= read -r crd; do
    if [ "$crd" = "$rhiza_crd" ]; then
        yq -o=json 'select(.apiVersion=="apiextensions.k8s.io/v1" and .kind=="CustomResourceDefinition"
            and .metadata.name=="rhizaclusters.rhiza.mrchypark.dev")' "$tmp/chart.yaml" >"$tmp/selected"
        jq -se 'select(length==1) | .[0] | select(any(.spec.versions[]; .name=="v1alpha2" and .served))' \
            "$tmp/selected" >"$tmp/raw" || fail 'expected exactly one RhizaCluster CRD serving v1alpha2'
    else
        shared_schema "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/$crd" >"$tmp/raw"
    fi
    # Never copy status, annotations, ownership, CA bundles or webhook targets.
    jq -e --arg name "$crd" 'select(.metadata.name==$name and
        (.spec.conversion.strategy // "None")=="None") |
        {apiVersion:"apiextensions.k8s.io/v1",kind:"CustomResourceDefinition",
         metadata:{name:$name},spec:(.spec | del(.conversion))}' "$tmp/raw" >"$tmp/$crd.json" ||
        fail "unexpected CRD or external conversion required: $crd"
done <"$tmp/names"

export KUBECONFIG="$tmp/config"
unset KUBERNETES_MASTER KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT
echo "starting isolated API: name=$name $label=$owner"
create_attempted=true
created_id=$(dk create --pull=never --privileged --cpu-shares=1536 -e GOMAXPROCS=2 --name "$name" --label "$label=$owner" \
    -p 127.0.0.1::6443 "$image" server --disable=traefik,servicelb,metrics-server,local-storage)
valid_id "$created_id" || fail 'invalid create response'
cid=$created_id
owned "$cid" || fail 'container ownership mismatch'
[ "$(dk inspect --type container -f '{{.Image}}' "$cid")" = "$image_id" ] ||
    fail 'K3s image ID mismatch'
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

# The API can be ready before containerd registers its CRI image service.
for attempt in $(seq 1 60); do
    if inside crictl --timeout=3s images -q >/dev/null 2>&1; then break; fi
    [ "$attempt" -lt 60 ] || fail 'private CRI image service not ready'
    sleep 2
done

# Conductor itself is pushed by kiri-ha.sh. Seed only its pinned dependencies.
cache=${KIRI_CACHE_CONTAINER:-}
if [ -n "$cache" ]; then
    cache=$(dk inspect --type container -f '{{.Id}}' -- "$cache")
    [ "$cache" != "$cid" ] && [ "$(dk inspect --type container -f '{{.Image}}' "$cache")" = "$image_id" ] ||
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
awk '$1=="image:" {print $2}' deploy/kiri/registry.yaml deploy/kiri/floci.yaml >>"$tmp/images"
if [ "$KIRI_CHECK" != live ]; then
    awk '$1=="image:" {print $2}' deploy/kiri/chaos.yaml >>"$tmp/images"
fi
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
