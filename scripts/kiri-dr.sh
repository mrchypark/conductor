#!/bin/sh
# Isolated GuardOnly reference-host DR proof. Never targets an existing cluster.
set -eu
umask 077
cd "$(dirname "$0")/.."
dir=deploy/kiri/dr
mode=${KIRI_CHECK:-dr}
case "$mode" in
    dr|ha-isolated|ha-dr-isolated) ;;
    *) echo 'KIRI_CHECK must be dr, ha-isolated or ha-dr-isolated' >&2; exit 1 ;;
esac
rhiza=$(jq -er ".InitImage" "$dir/../runtime.json")
ns=conductor-dr-check-$(openssl rand -hex 6)
tmp=$(mktemp -d)
nsuid=
app=
sqlpod=
pf=
role_uid=
binding_uid=
experiment_uid=
kc() { kubectl --context kiri --namespace "$ns" "$@"; }
remove_owned() {
    [ -n "$3" ] || return 0
    case "$1" in
        clusterrole|clusterrolebinding) rkc() { kubectl --context kiri "$@"; } ;;
        *) rkc() { kc "$@"; } ;;
    esac
    current=$(rkc get "$1" "$2" --ignore-not-found -o jsonpath='{.metadata.uid}') || return 1
    [ -n "$current" ] || return 0
    if [ "$current" != "$3" ]; then
        echo "Refusing deletion: $1/$2 identity changed" >&2
        return 1
    fi
    rkc delete "$1" "$2" --timeout=60s || return 1
    left=$(rkc get "$1" "$2" --ignore-not-found -o name) || return 1
    [ -z "$left" ]
}
disconnect() {
    if [ -n "$pf" ]; then
        kill "$pf" 2>/dev/null || :
        wait "$pf" 2>/dev/null || :
        pf=
    fi
}
cleanup() {
    rc=$?
    trap - EXIT INT TERM
    disconnect
    remove_owned podchaos conductor-once "$experiment_uid" || rc=1
    remove_owned clusterrolebinding "$ns" "$binding_uid" || rc=1
    remove_owned clusterrole "$ns" "$role_uid" || rc=1
    if [ -n "$nsuid" ]; then
        if [ "$(kubectl --context kiri get ns "$ns" -o jsonpath='{.metadata.uid}')" = "$nsuid" ]; then
            if [ "$rc" != 0 ]; then
                kc get pods || :
                kc logs operator --tail=6 || :
                kc logs -l rhiza.mrchypark.dev/cluster-uid -c sql --tail=5 --prefix --ignore-errors || :
                if [ -n "$app" ]; then
                    kc logs "$app" -c conductor --tail=8 || :
                    kc logs "$app" -c tunnel --tail=4 || :
                fi
            fi
            kubectl --context kiri delete namespace "$ns" --timeout=150s || rc=1
            left=$(kubectl --context kiri get namespace "$ns" --ignore-not-found -o name) || rc=1
            [ -z "$left" ] || rc=1
        else
            echo "Namespace identity changed or not verifiable: $ns" >&2
            rc=1
        fi
    fi
    find "$tmp" -depth -delete || rc=1
    [ ! -e "$tmp" ] || rc=1
    if [ "$rc" = 0 ]; then echo "Cleanup verified: $ns and temporary files absent"; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
forward() {
    disconnect
    : >"$tmp/pf"
    kubectl --context kiri -n "$ns" port-forward --address 127.0.0.1 "pod/$1" ":$2" >"$tmp/pf" 2>&1 &
    pf=$!
    for _ in $(seq 1 60); do
        port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\).*/\1/p' "$tmp/pf")
        if [ -n "$port" ]; then base=http://127.0.0.1:$port; return; fi
        sleep 0.5
    done
    cat "$tmp/pf"; exit 1
}
http() { curl --noproxy '*' --max-time 90 --fail-with-body -sS "$@"; }
render() {
    sed "s/NS_ID/$ns/g;s|IMAGE_REF|$image|g;s|RHIZA_IMAGE|$rhiza|g;s/SOURCE_UID/$source_uid/g;s/APP_NAME/$app/g;s/SQL_POD/$sqlpod/g" "$dir/$1.yaml"
}
source_uid=
archive=${1:-$tmp/image.tar}
if [ "$#" = 0 ]; then
    mkdir "$tmp/build"
    CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -mod=readonly -trimpath -o "$tmp/build/conductor" ./cmd/conductor
    docker buildx build --builder kiri-build --platform linux/arm64 --provenance=false \
        --output "type=oci,dest=$archive" -f "$dir/Dockerfile" "$tmp/build"
fi
mkdir "$tmp/oci"
tar -xf "$archive" -C "$tmp/oci"
blobs=$tmp/oci/blobs/sha256
manifest=$blobs/$(jq -er '.manifests[0].digest|split(":")[1]' "$tmp/oci/index.json")
media=$(jq -er .mediaType "$manifest")
nsuid=$(kubectl --context kiri create namespace "$ns" -o jsonpath='{.metadata.uid}')
test -n "$nsuid"
echo "$ns created"
kc create -f deploy/kiri/registry.yaml -f deploy/kiri/floci.yaml
kc wait --for=condition=Ready pod/registry pod/floci --timeout=180s
forward floci 4566
http --retry 5 --retry-connrefused --aws-sigv4 aws:amz:us-east-1:s3 -u test:test -X PUT "$base/conductor"
forward registry 5000
for digest in $(jq -r '.config.digest,.layers[].digest' "$manifest"); do
    http -D "$tmp/header" -X POST "$base/v2/conductor/blobs/uploads/"
    location=$(awk 'tolower($1)=="location:"{print $2}' "$tmp/header" | tr -d '\r')
    case "$location" in /v2/conductor/*) ;; *) exit 1;; esac
    http -T "$blobs/${digest#sha256:}" "$base$location&digest=$digest"
done
http -H "Content-Type: $media" -T "$manifest" "$base/v2/conductor/manifests/$ns"
disconnect
digest=sha256:$(shasum -a 256 "$manifest" | awk '{print $1}')
image=127.0.0.1:$(kc get svc registry -o jsonpath='{.spec.ports[0].nodePort}')/conductor@$digest
echo "$image"
printf 'kiri-dr-test-%s' "$(openssl rand -hex 32)" >"$tmp/token"
printf 'Authorization: Bearer %s\n' "$(cat "$tmp/token")" >"$tmp/auth"
immutable_secret() {
    kc create secret generic "$1" --from-file="$2" --dry-run=client -o json |
        jq '.immutable=true' | kc create -f -
}
immutable_secret sql-client "token=$tmp/token"
sql_uid=$(kc get secret sql-client -o jsonpath='{.metadata.uid}')
sql_hash=$(shasum -a 256 "$tmp/token")
jq -e --rawfile token "$tmp/token" --arg image "$rhiza" \
    'select($token|length==64) |
     .Storage.admin_token=$token | .InitImage=$image | .WriterImage=$image |
     select(.WriterImage != "RHIZA_IMAGE" and .InitImage != "RHIZA_IMAGE")' \
    "$dir/runtime.json" >"$tmp/runtime.json"
immutable_secret runtime "runtime.json=$tmp/runtime.json"
for part in host operator source; do render "$part" | kc create -f -; done
source_uid=$(kc get rhizacluster source -o jsonpath='{.metadata.uid}')
test -n "$source_uid"
pods() {
    kc get pods -l "rhiza.mrchypark.dev/cluster-uid=$1" -o json |
        jq -er '[.items[]|select(.status.containerStatuses[0].ready)|.metadata.name]|select(length==3)|.[]'
}
wait_voters() {
    for _ in $(seq 1 120); do
        if pods "$1" >"$tmp/pods"; then cat "$tmp/pods"; return; fi
        sleep 2
    done
    echo "Voters not ready for $1" >&2; exit 1
}
wait_voters "$source_uid"
render service | kc create -f -
service_uid=$(kc get svc rhiza-sql -o jsonpath='{.metadata.uid}')
survivors() {
    kc get pods -l "rhiza.mrchypark.dev/cluster-uid=$source_uid" -o json |
        jq -er '[.items[] | select(.metadata.deletionTimestamp==null and any(.status.conditions[]?; .type=="Ready" and .status=="True")) | .metadata.name] | select(length==2) | sort[]'
}
# kubectl port-forward pins one Pod. Match all ready Service endpoints to
# the expected cluster before starting a fresh, narrowly scoped tunnel.
start_app() {
    app=$1
    pods "$2" >"$tmp/voters"
    sort "$tmp/voters" >"$tmp/expected"
    for _ in $(seq 1 30); do
        kc get endpointslice -l kubernetes.io/service-name=rhiza-sql -o json |
            jq -r '[.items[].endpoints[] | select(.conditions.ready) | .targetRef.name] | sort[]' >"$tmp/endpoints"
        if cmp -s "$tmp/expected" "$tmp/endpoints"; then break; fi
        sleep 1
    done
    cmp "$tmp/expected" "$tmp/endpoints"
    sqlpod=${3:-$(head -1 "$tmp/endpoints")}
    grep -Fxq "$sqlpod" "$tmp/endpoints"
    render tunnel | kc create -f -
    render conductor | kc create -f -
    for _ in $(seq 1 110); do
        if kc get pod "$app" -o json | jq -e 'any(.status.conditions[]?; .type=="Ready" and .status=="True")' >/dev/null; then
            forward "$app" 8080
            http "$base/readyz"
            echo "$app ready via loopback tunnel to $sqlpod"
            return
        fi
        if kc get pod "$app" -o json | jq -e 'any(.status.containerStatuses[]?;
            .state.terminated or (.state.waiting.reason | IN("CreateContainerError","RunContainerError","ImagePullBackOff")))' >/dev/null; then
            echo "$app failed to start" >&2
            exit 1
        fi
        sleep 2
    done
    exit 1
}
endpoint=/v1/workspaces/ws-local/executions
workspace='X-Workspace-Id: ws-local'
submit() {
    id=$1
    expected=$2
    shift 2
    body=$(jq -nc --arg id "$id" '{execution_request_id:$id,workspace_id:"ws-local",handler:"payload.echo",handler_version:"1",operation:"echo",actor:{type:"service",id:"proof"},idempotency_key:$id,input:{marker:$id}}')
    code=$(http -o "$tmp/response" -w '%{http_code}' -H "$workspace" -H 'Content-Type: application/json' "$@" --data "$body" "$base$endpoint") || { cat "$tmp/response"; exit 1; }
    echo "POST $id HTTP $code"
    [ "$code" = "$expected" ]
    jq -e --arg id "exec_$id" '.id==$id' "$tmp/response" >/dev/null
}
verify() {
    for _ in $(seq 1 30); do
        http -H "$workspace" "$base$endpoint/exec_$1" >"$tmp/result"
        if jq -e --arg id "$1" '.id==("exec_"+$id) and .status=="succeeded" and .output.marker==$id' "$tmp/result" >/dev/null; then
            jq -c '{id,status,output}' "$tmp/result"
            return
        fi
        sleep 2
    done
    cat "$tmp/result"; exit 1
}
prove_ha() {
    # Keep the first tunnel on a survivor. A second app will be pinned to
    # the new Pod to prove it can itself serve linearizable reads and writes.
    cp "$tmp/expected" "$tmp/original-pods"
    victim=$(tail -1 "$tmp/original-pods")
    test "$victim" != "$sqlpod"
    victim_uid=$(kc get pod "$victim" -o jsonpath='{.metadata.uid}')
    echo "Fixed tunnel=$sqlpod; one-shot PodKill=$victim ($victim_uid)"
    sed "s/NS_ID/$ns/g;s/VICTIM/$victim/g" deploy/kiri/pod-kill.yaml >"$tmp/kill.yaml"
    kc create --dry-run=server -f "$tmp/kill.yaml"
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -keyout "$tmp/key" -out "$tmp/crt" -subj /CN=localhost 2>/dev/null
    kc create secret tls chaos-tls --cert="$tmp/crt" --key="$tmp/key"
    role_uid=$(kc create clusterrole "$ns" --verb=get,list,watch --resource=remoteclusters.chaos-mesh.org -o jsonpath='{.metadata.uid}')
    binding_uid=$(kc create clusterrolebinding "$ns" --clusterrole="$ns" --serviceaccount="$ns:chaos-local" -o jsonpath='{.metadata.uid}')
    sed "s/NS_ID/$ns/g;s/VICTIM/$victim/g" deploy/kiri/chaos.yaml | kc create -f -
    for _ in $(seq 1 60); do
        if kc logs chaos-local 2>/dev/null | grep -q 'Starting workers.*podchaos-pipeline'; then break; fi
        sleep 2
    done
    kc logs chaos-local | grep 'Starting workers.*podchaos-pipeline'
    test "$(kc get pod "$victim" -o jsonpath='{.metadata.uid}')" = "$victim_uid"
    experiment_uid=$(kc create -f "$tmp/kill.yaml" -o jsonpath='{.metadata.uid}')
    kc wait --for=delete "pod/$victim" --timeout=60s
    for _ in $(seq 1 15); do
        kc get podchaos conductor-once -o json >"$tmp/experiment"
        if jq -e '.status.experiment.containerRecords[0].injectedCount==1' "$tmp/experiment" >/dev/null; then break; fi
        sleep 1
    done
    jq -e --arg target "$ns/$victim" '.status.experiment.containerRecords |
        select(length==1 and .[0].id==$target and .[0].injectedCount==1 and
        any(.[0].events[]; .operation=="Apply" and .type=="Succeeded"))' "$tmp/experiment"
    # One-shot PodKill records recovery when its finalizer runs on deletion.
    # Verify the event for this exact experiment UID, not just the shared name.
    remove_owned podchaos conductor-once "$experiment_uid"
    for _ in $(seq 1 15); do
        kc get events --field-selector "involvedObject.uid=$experiment_uid,reason=Recovered" -o json >"$tmp/recovery"
        if jq -e --arg target "$ns/$victim" 'any(.items[]; .message|endswith($target))' "$tmp/recovery" >/dev/null; then break; fi
        sleep 1
    done
    jq -e --arg target "$ns/$victim" '.items[]|select(.type=="Normal" and (.message|endswith($target)))|{reason,message}' "$tmp/recovery"
    experiment_uid=
    http --retry 8 --retry-delay 2 --retry-max-time 30 "$base/readyz"
    verify before
    submit survivor 200
    verify survivor
    if [ "$mode" = ha-dr-isolated ]; then
        cp "$tmp/result" "$tmp/survivor"
        grep -Fxv "$victim" "$tmp/original-pods" >"$tmp/survivors"
        survivors >"$tmp/current-pods"
        cmp "$tmp/survivors" "$tmp/current-pods"
        return
    fi
    for _ in $(seq 1 60); do
        if pods "$source_uid" >"$tmp/pods"; then break; fi
        sleep 2
    done
    if ! pods "$source_uid" >"$tmp/pods"; then
        kc get pods -l "rhiza.mrchypark.dev/cluster-uid=$source_uid"
        kc logs operator --tail=5
        verify before
        verify survivor
        echo "BLOCKED: survivor served both results but 3/3 SQL voters did not recover within 120s" >&2
        exit 2
    fi
    sort "$tmp/pods" >"$tmp/current-pods"
    replacement=$(comm -13 "$tmp/original-pods" "$tmp/current-pods")
    test "$(comm -23 "$tmp/original-pods" "$tmp/current-pods")" = "$victim"
    test -n "$replacement"
    test "$(kc get pod "$replacement" -o jsonpath='{.metadata.uid}')" != "$victim_uid"
    echo "Replacement: $victim -> $replacement"
    start_app conductor-replacement "$source_uid" "$replacement"
    verify before
    jq -es '.[0]==.[1]' "$tmp/original" "$tmp/result"
    verify survivor
    submit replacement 200
    verify replacement
    forward conductor-before 8080
    verify replacement
    kc get svc rhiza-sql -o json | jq -e --arg uid "$source_uid" --arg svc "$service_uid" \
        '.metadata.uid==$svc and .spec.selector["rhiza.mrchypark.dev/cluster-uid"]==$uid'
    echo "PASS: GuardOnly PodKill, 3/3 voters, survivor and replacement read/write; no tunnel failover tested"
}
start_app conductor-before "$source_uid"
submit before 200
verify before
cp "$tmp/result" "$tmp/original"
if [ "$mode" != dr ]; then
    prove_ha
    if [ "$mode" = ha-isolated ]; then exit 0; fi
fi
disconnect
kc delete pod "$app" --timeout=60s
app=
rounds=120
if [ "$mode" = ha-dr-isolated ]; then
    survivors >"$tmp/current-pods"
    cmp "$tmp/survivors" "$tmp/current-pods"
    kc get pods -l "rhiza.mrchypark.dev/cluster-uid=$source_uid"
    echo "Requesting guarded restore with 2/3 original voters: $source_uid"
    rounds=45
fi
# Seal only this run's new guarded source. Do not retry a write or edit status.
kc annotate service rhiza-sql rhiza.mrchypark.dev/recover-source-uid="$source_uid"
for _ in $(seq 1 "$rounds"); do
    target=$(kc get svc rhiza-sql -o json | jq -er --arg uid "$service_uid" \
        'select(.metadata.uid==$uid)|.spec.selector["rhiza.mrchypark.dev/cluster-uid"]')
    if [ -n "$target" ] && [ "$target" != "$source_uid" ]; then break; fi
    sleep 2
done
if [ "$target" = "$source_uid" ]; then
    kc get svc rhiza-sql -o json | jq '{selector:.spec.selector,request:.metadata.annotations["rhiza.mrchypark.dev/recover-source-uid"]}'
    kc get rhizaclusters -o json | jq '[.items[]|{name:.metadata.name,uid:.metadata.uid,generation:.status.authority.generation,transition:.status.authority.transition}]'
    kc get deploy
    kc logs operator --tail=6
    echo "BLOCKED: no guarded Service cutover after $((rounds * 2))s" >&2
    exit 2
fi
kc get rhizacluster source -o json | jq -e --arg target "$target" --arg svc "$service_uid" \
    '.status.authority.transition|select(.manual and .serviceUID==$svc and .targetClusterUID==$target)|{operationID,targetClusterUID}'
echo "source=$source_uid target=$target"
wait_voters "$target"
kc get cm -o json | jq -e 'any(.items[]; .immutable and .data.anchor and .data.assignment)'
forward floci 4566
obj() { http --aws-sigv4 aws:amz:us-east-1:s3 -u test:test "$base/conductor$1"; }
obj '?list-type=2' >"$tmp/list"
key=$(tr '<' '\n' <"$tmp/list" | sed -n 's/^Key>\(.*fork\/result.json\)$/\1/p')
test -n "$key"
obj "/$key" | jq -e 'select(.tip>0)|{tip,manifest_hash}'
# The old pods remain alive but cannot write. Check each directly.
if [ "$mode" = ha-dr-isolated ]; then
    old=$(cat "$tmp/survivors")
else
    old=$(pods "$source_uid")
fi
for pod in $old; do
    forward "$pod" 8080
    jq -nc --arg p "$pod" '{request_id:("stale-"+$p),sql:"CREATE TABLE stale_probe(id TEXT PRIMARY KEY)"}' >"$tmp/probe"
    code=$(curl --noproxy '*' -sS --max-time 30 -o "$tmp/denied" -w '%{http_code}' \
        -H "@$tmp/auth" -H 'Content-Type: application/json' --data-binary "@$tmp/probe" "$base/execute")
    echo "$pod stale write HTTP $code"
    test "$code" = 503
    kc logs "$pod" -c sql --tail=50 | grep -q 'operation=execute code=durability_unavailable'
done
start_app conductor-after "$target"
verify before
jq -es '.[0]==.[1]' "$tmp/original" "$tmp/result"
if [ "$mode" = ha-dr-isolated ]; then
    verify survivor
    jq -es '.[0]==.[1]' "$tmp/survivor" "$tmp/result"
fi
submit after 200
verify after
verify before
echo "PASS: Conductor HTTP readback and new write through the same Service"
