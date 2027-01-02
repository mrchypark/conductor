#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")/.."
dir=deploy/kiri
case ${KIRI_CHECK:-ha} in
    baseline|ha|ha-isolated|dr) ;;
    *) echo 'KIRI_CHECK must be baseline, ha, ha-isolated or dr' >&2; exit 1 ;;
esac
ns=conductor-proof-$(openssl rand -hex 6)
tmp=$(mktemp -d)
owned=no
role=no
binding=no
experiment=no
quota=no
pf=
kc() { kubectl --context kiri --namespace "$ns" "$@"; }
disconnect() {
    if [ -n "$pf" ]; then
        kill "$pf" 2>/dev/null || :
        wait "$pf" 2>/dev/null || :
        pf=
    fi
}
remove_experiment() {
    kc delete podchaos conductor-once --ignore-not-found --timeout=60s || return 1
    remaining=$(kc get podchaos conductor-once --ignore-not-found -o name) || return 1
    [ -z "$remaining" ] || return 1
    experiment=no
}
release_quota() {
    kc delete resourcequota conductor-dr --ignore-not-found --timeout=60s || return 1
    remaining=$(kc get resourcequota conductor-dr --ignore-not-found -o name) || return 1
    [ -z "$remaining" ] || return 1
    quota=no
}
service_target() {
    kc get svc conductor -o json | jq -er --arg svc "$service_uid" '
        select(.metadata.uid==$svc and .spec.selector["rhiza.mrchypark.dev/generation"]=="0")
        | .spec.selector["rhiza.mrchypark.dev/cluster-uid"] | select(length>0)'
}
source_state() {
    kc get pods -l "$selector" -o json | jq -ec '
        [.items[] |
         ([.status.containerStatuses[]? | select(.name=="conductor")][0]) as $c |
         {key:.metadata.name,value:{uid:.metadata.uid,container:$c.containerID,
          live:(.metadata.deletionTimestamp==null and $c.state.running!=null),
          ready:$c.ready,image:(.spec.containers[]|select(.name=="conductor").image)}}]
        | from_entries'
}
check_survivor() {
    jq -e --slurpfile old "$tmp/original" --arg survivor "$survivor" --arg mode "$1" '
        ($mode!="alone" or keys==[$survivor]) and
        (.[$survivor] | .live and .uid==$old[0][$survivor].uid and
         .container==$old[0][$survivor].container and .image==$old[0][$survivor].image)' "$tmp/current" >/dev/null
}
start_isolated() {
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -keyout "$tmp/key" -out "$tmp/crt" -subj /CN=localhost 2>/dev/null
    kc create secret tls chaos-tls --cert="$tmp/crt" --key="$tmp/key"
    kubectl --context kiri create clusterrole "$ns" --verb=get,list,watch --resource=remoteclusters.chaos-mesh.org
    role=yes
    kubectl --context kiri create clusterrolebinding "$ns" --clusterrole="$ns" --serviceaccount="$ns:chaos-local"
    binding=yes
    sed "s/NS_ID/$ns/g;s/VICTIM/$1/g;s/verbs: \[delete\]/verbs: [$2]/g" "$dir/chaos.yaml" | kc create -f -
    for _ in $(seq 1 60); do
        if kc logs chaos-local 2>/dev/null | grep -q 'Starting workers.*podchaos-pipeline'; then break; fi
        sleep 2
    done
    kc logs chaos-local | grep 'Starting workers.*podchaos-pipeline'
}
cleanup() {
    rc=$?
    trap - EXIT INT TERM
    disconnect
    if [ "$quota" = yes ]; then
        release_quota || rc=1
    fi
    if [ "$experiment" = yes ]; then
        remove_experiment || rc=1
    fi
    for kind in clusterrolebinding clusterrole; do
        if [ "$kind" = clusterrolebinding ]; then created=$binding; else created=$role; fi
        if [ "$created" = yes ]; then
            kubectl --context kiri delete "$kind" "$ns" || rc=1
            left=$(kubectl --context kiri get "$kind" "$ns" --ignore-not-found -o name) || rc=1
            [ -z "$left" ] || rc=1
        fi
    done
    if [ "$owned" = yes ]; then
        if [ "$rc" != 0 ]; then
            kc get pods || :
            kc get events --field-selector type=Warning --sort-by=.lastTimestamp | tail -6 || :
            kc logs operator --tail=4 || :
            kc logs -l rhiza.mrchypark.dev/cluster-uid -c conductor --tail=4 || :
        fi
        kubectl --context kiri delete namespace "$ns" --timeout=480s || rc=1
        left=$(kubectl --context kiri get namespace "$ns" --ignore-not-found -o name) || rc=1
        [ -z "$left" ] || rc=1
    fi
    find "$tmp" -depth -delete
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
# Rhiza Core v0.57.0; operator and init share the v0.1.10 OCI index (chart 0.1.10).
rhiza=$(jq -er ".InitImage" "$dir/runtime.json")
source_uid=
render() { sed "s/NS_ID/$ns/g;s|IMAGE_REF|$image|g;s|RHIZA_IMAGE|$rhiza|g;s/SOURCE_UID/$source_uid/g" "$dir/$1.yaml"; }
archive=${1:-$tmp/image.tar}
if [ "$#" = 0 ]; then
    docker buildx build --builder kiri-build --platform linux/arm64 --provenance=false --build-arg GO_TAGS=s3 --output "type=oci,dest=$archive" .
fi
mkdir "$tmp/oci"
tar -xf "$archive" -C "$tmp/oci"
blobs=$tmp/oci/blobs/sha256
manifest=$blobs/$(jq -er '.manifests[0].digest|split(":")[1]' "$tmp/oci/index.json")
media=$(jq -er .mediaType "$manifest")
kubectl --context kiri create namespace "$ns"
owned=yes
kc create -f "$dir/registry.yaml" -f "$dir/floci.yaml"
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
openssl rand -hex 32 | tr -d '\n' >"$tmp/token"
jq -e --rawfile token "$tmp/token" --arg writer "$image" \
    'select($token|length==64) | .Storage.admin_token=$token | .WriterImage=$writer |
     select(.WriterImage != "IMAGE_REF" and .InitImage != "RHIZA_IMAGE")' \
    "$dir/runtime.json" >"$tmp/runtime.json"
kc create secret generic runtime --from-file="$tmp/runtime.json" --dry-run=client -o json |
    jq '.immutable=true' | kc create -f -
for part in host operator cluster; do render "$part" | kc create -f -; done
source_uid=$(kc get rhizacluster conductor -o jsonpath='{.metadata.uid}')
test -n "$source_uid"
# GuardOnly reconciles the bound Service during initialization, before readiness.
render service | kc create -f -
service_uid=$(kc get svc conductor -o jsonpath='{.metadata.uid}')
selector=rhiza.mrchypark.dev/cluster-uid=$source_uid
for _ in $(seq 1 30); do
    if [ -n "$(kc get deploy -l "$selector" -o name)" ]; then break; fi
    sleep 2
done
kc wait --for=jsonpath='{.status.readyReplicas}'=3 deployment -l "$selector" --timeout=480s
kc get pods -l "$selector" -o wide
kc get pods -l "$selector" -o json | jq -e --arg digest "$digest" '
    .items | length==3 and all(.[];
      (.status.containerStatuses[0].imageID | endswith($digest)) and
      any(.spec.containers[0].env[]; .name=="RHIZA_GENERATION_GUARD" and .value=="before-ack-v1") and
      any(.spec.containers[0].env[]; .name=="CONDUCTOR_WORKER_ID" and .valueFrom.fieldRef.fieldPath=="metadata.name"))'
pods=$(kc get pods -l "$selector" -o json | jq -er '[.items[]|select(.status.containerStatuses[0].ready)|.metadata.name]|select(length==3)|.[]')
endpoint=/v1/workspaces/ws-local/executions
workspace='X-Workspace-Id: ws-local'
submit() {
    id=$1
    expected=$2
    shift 2
    body=$(jq -nc --arg id "$id" '{execution_request_id:$id,workspace_id:"ws-local",handler:"payload.echo",handler_version:"1",operation:"echo",actor:{type:"service",id:"proof"},idempotency_key:$id,input:{marker:$id}}')
    code=$(curl --noproxy "*" --max-time 90 -sS -o "$tmp/response" -w '%{http_code}' -H "$workspace" -H 'Content-Type: application/json' "$@" --data "$body" "$base$endpoint") || { cat "$tmp/response"; exit 1; }
    echo "POST $id HTTP $code"
    [ "$code" = "$expected" ] || { jq -c '.error' "$tmp/response" >&2; exit 1; }
    if [ "$expected" = 503 ]; then
        jq -e '.error=="storage unavailable"' "$tmp/response" >/dev/null
        return
    fi
    jq -e --arg id "exec_$id" '.id==$id' "$tmp/response" >/dev/null
}
verify() {
    for _ in $(seq 1 30); do
        http --retry 4 --retry-delay 2 --retry-max-time 45 -H "$workspace" "$base$endpoint/exec_$1" -o "$tmp/result"
        if jq -e --arg id "$1" '.id==("exec_"+$id) and .status=="succeeded" and .output.marker==$id' "$tmp/result" >/dev/null; then
            jq -c '{id,status,output}' "$tmp/result"
            return
        fi
        sleep 2
    done
    cat "$tmp/result"; exit 1
}
forward "$(echo "$pods" | head -1)" 8080
submit sync 200
submit queued 202 -H 'Prefer: respond-async'
for pod in $pods; do
    echo "$pod"
    forward "$pod" 8080
    http "$base/healthz"
    http --retry 6 --retry-delay 2 --retry-max-time 45 "$base/readyz"
    verify sync
    verify queued
done
# No leader inference: the managed host exposes readiness, not a leader API.
disconnect
kc get rhizacluster conductor -o json | jq -e '{desired:.spec.replicas,members:(.status.bootstrapPlan.members|length),applicationInit:.status.applicationInit.state} | ., (.desired==3 and .applicationInit=="Consumed" and .members==3)'
forward floci 4566
http --aws-sigv4 aws:amz:us-east-1:s3 -u test:test "$base/conductor?list-type=2" >"$tmp/list"
grep -q '<Key>' "$tmp/list"
echo "Floci archive objects (first page): $(grep -o '<Key>' "$tmp/list" | wc -l)"
disconnect
if [ "${KIRI_CHECK:-ha}" = baseline ]; then exit 0; fi
# Recovery is an independent run; never treat object presence as restore proof.
if [ "${KIRI_CHECK:-ha}" = dr ]; then
    test -n "$service_uid"
    armed=""
    for _ in $(seq 1 60); do
        armed=$(kc get svc conductor -o jsonpath='{.metadata.annotations.rhiza\.mrchypark\.dev/embedded-guard-armed}' 2>/dev/null || true)
        if [ -n "$armed" ]; then break; fi
        sleep 2
    done
    if [ -z "$armed" ]; then
        echo 'BLOCKED: embedded guard did not arm on Service conductor' >&2
        exit 2
    fi
    echo "Service armed: $armed"
    grace=$(jq -er '.Policy.failureGraceSeconds | select(. > 0)' "$tmp/runtime.json")
    survivor=$(echo "$pods" | head -1)
    victims=$(echo "$pods" | tail -2 | paste -sd, -)
    sed "s/NS_ID/$ns/g;s/VICTIMS/$victims/g" \
        "$dir/pod-failure.yaml" >"$tmp/failure.yaml"
    kc create --dry-run=server -f "$tmp/failure.yaml"
    start_isolated "$victims" delete
    kc get rhizaclusters -o json | jq -e --arg source "$source_uid" '[.items[].metadata.uid]==[$source]'
    # Block only new Pod objects in this disposable namespace, not the recovery CR.
    quota=yes
    kc create quota conductor-dr --hard=pods=0
    kc wait --for=jsonpath='{.status.hard.pods}'=0 resourcequota/conductor-dr --timeout=60s
    source_state >"$tmp/original"
    jq -e --arg pods "$pods" --arg image "$image" '
        (keys == ($pods|split("\n")|sort)) and
        all(.[]; .live and .ready and .image==$image and (.container|length)>0)' "$tmp/original"
    test "$(service_target)" = "$source_uid"
    forward "$survivor" 8080
    http --retry 6 --retry-delay 2 --retry-max-time 45 "$base/readyz"
    experiment=yes
    kc create -f "$tmp/failure.yaml"
    absent_since=
    deadline=$(( $(date +%s) + 90 ))
    while :; do
        kc get podchaos conductor-once -o json >"$tmp/experiment"
        source_state >"$tmp/current"
        if check_survivor alone; then
            if [ -z "$absent_since" ]; then absent_since=$(date +%s); fi
        else
            absent_since=
        fi
        if jq -e --arg ns "$ns" --arg victims "$victims" '
            .status.experiment.containerRecords |
            (map(.id)|sort)==($victims|split(",")|map($ns+"/"+.)|sort) and
            all(.[]; .injectedCount==1 and
                any(.events[]; .operation=="Apply" and .type=="Succeeded"))' \
            "$tmp/experiment" >/dev/null 2>&1 && [ -n "$absent_since" ]; then
            http "$base/healthz"
            ready=$(curl --noproxy '*' --max-time 10 -sS -o /dev/null -w '%{http_code}' "$base/readyz")
            if [ "$ready" = 503 ]; then break; fi
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo 'BLOCKED: two Apply successes and live survivor readiness loss not proved' >&2
            exit 2
        fi
        sleep 2
    done
    disconnect
    test "$(service_target)" = "$source_uid"
    echo "PodChaos applied to $victims; $survivor healthy but /readyz HTTP 503"
    # A pod-kill is irreversible; the quota now holds the two vacancies.
    remove_experiment
    deadline=$(( $(date +%s) + grace + 180 ))
    while :; do
        source_state >"$tmp/current"
        check_survivor alone || { echo 'BLOCKED: lost two-voter fault or original survivor' >&2; exit 2; }
        target=$(kc get rhizaclusters -o json | jq -er --arg source "$source_uid" '
            [.items[] | select(.metadata.uid!=$source)] |
            if length==0 then "" elif length==1 and .[0].metadata.deletionTimestamp==null
            then .[0].metadata.uid else error("ambiguous recovery target") end')
        now=$(date +%s)
        # Whole-second timestamps can round the observed interval up by almost 1s.
        if [ -n "$target" ] && [ "$((now - absent_since))" -gt 60 ]; then break; fi
        if [ "$now" -ge "$deadline" ]; then
            echo 'BLOCKED: no recovery RhizaCluster during sustained quorum loss' >&2
            exit 2
        fi
        sleep 1
    done
    release_quota
    echo "Recovery target $target; released Pod quota after $((now - absent_since))s"
    deadline=$(( $(date +%s) + 480 ))
    while :; do
        selected=$(service_target)
        source_state >"$tmp/current"
        check_survivor present
        if [ "$selected" = "$target" ]; then break; fi
        test "$selected" = "$source_uid"
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo 'BLOCKED: no guarded Service cutover' >&2
            exit 2
        fi
        sleep 2
    done
    kc get rhizacluster conductor -o json | jq -e --arg svc "$service_uid" --arg target "$target" --arg source "$source_uid" '
        select(.metadata.uid==$source and .spec.automaticRecovery=="A")
        | .status.authority.transition | select(.manual!=true and .serviceUID==$svc and
            .targetClusterUID==$target and (.operationID|length)>0)
        | {operationID,targetClusterUID}'
    target_selector="rhiza.mrchypark.dev/cluster-uid=$target,rhiza.mrchypark.dev/generation=0"
    kc wait --for=jsonpath='{.status.readyReplicas}'=3 deployment -l "rhiza.mrchypark.dev/cluster-uid=$target" --timeout=480s
    restored=$(kc get pods -l "$target_selector" -o json |
        jq -er --arg image "$image" '[.items[] | select(.metadata.deletionTimestamp==null and
            .spec.containers[0].image==$image and .status.containerStatuses[0].ready and
            any(.spec.containers[0].env[]; .name=="RHIZA_GENERATION_GUARD" and .value=="before-ack-v1"))
            | .metadata.name] | select(length==3) | .[]')
    for pod in $restored; do
        echo "restored reader: $pod"
        forward "$pod" 8080
        verify sync
        verify queued
    done
    submit after-restore 202 -H 'Prefer: respond-async'
    for pod in $restored; do
        forward "$pod" 8080
        verify after-restore
    done
    # A transport failure is not evidence that storage rejected a stale writer.
    test "$(service_target)" = "$target"
    source_state >"$tmp/current"
    check_survivor present
    forward "$survivor" 8080
    submit "stale" 503 -H 'Prefer: respond-async'
    for pod in $restored; do
        forward "$pod" 8080
        code=$(curl --noproxy '*' --max-time 30 -sS -o "$tmp/absent" -w '%{http_code}' -H "$workspace" "$base$endpoint/exec_stale")
        echo "$pod GET exec_stale HTTP $code"
        [ "$code" = 404 ]
        jq -e '.error=="execution not found"' "$tmp/absent" >/dev/null
        verify after-restore
    done
    test "$(service_target)" = "$target"
    echo 'Guarded cutover and readback passed; source rejected a write with storage unavailable.'
    exit 0
fi
victim=$(echo "$pods" | head -1)
sed "s/NS_ID/$ns/g;s/VICTIM/$victim/g" "$dir/pod-kill.yaml" >"$tmp/kill.yaml"
kc create --dry-run=server -f "$tmp/kill.yaml"
if [ "${KIRI_CHECK:-ha}" = ha-isolated ]; then
    start_isolated "$victim" delete
elif ! kubectl --context kiri get pods -A -o json | jq -e 'any(.items[]; .metadata.deletionTimestamp==null and any(.spec.containers[]; .image|test("chaos-mesh/chaos-mesh:|chaos-controller-manager")) and any(.status.conditions[]?; .type=="Ready" and .status=="True"))' >/dev/null; then
    echo 'SKIP: no Ready Chaos Mesh controller; failover and replacement unverified' >&2
    exit 2
fi
survivor=$(echo "$pods" | sed -n '2p')
forward "$survivor" 8080
kc create -f "$tmp/kill.yaml"
experiment=yes
kc wait --for=delete "pod/$victim" --timeout=60s
for _ in $(seq 1 10); do
    kc get podchaos conductor-once -o json >"$tmp/experiment"
    if jq -e '.status.experiment.containerRecords[0].injectedCount==1' "$tmp/experiment" >/dev/null; then break; fi
    sleep 1
done
jq -e --arg target "$ns/$victim" '.status.experiment.containerRecords | select(length==1 and .[0].id==$target and .[0].injectedCount==1 and any(.[0].events[]; .operation=="Apply" and .type=="Succeeded"))' "$tmp/experiment"
remove_experiment
verify sync
verify queued
submit recovered 202 -H 'Prefer: respond-async'
verify recovered
disconnect
kc wait --for=jsonpath='{.status.readyReplicas}'=3 deployment -l "$selector" --timeout=480s
replacement=$(kc get pods -l "$selector" -o json | jq -er --arg old "$pods" '[.items[]|select(.status.containerStatuses[0].ready)|.metadata.name] - ($old|split("\n")) | select(length==1) | .[0]')
echo "replacement $victim -> $replacement"
forward "$replacement" 8080
verify sync
verify queued
verify recovered
