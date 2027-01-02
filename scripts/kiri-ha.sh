#!/bin/sh
set -eu
umask 077
cd "$(dirname "$0")/.."
dir=deploy/kiri
case ${KIRI_CHECK:-ha} in
    baseline|ha|ha-isolated|dr|live) ;;
    *) echo 'KIRI_CHECK must be baseline, ha, ha-isolated, dr or live' >&2; exit 1 ;;
esac
ns=conductor-proof-$(openssl rand -hex 6)
tmp=$(mktemp -d)
ns_uid=
role_uid=
binding_uid=
experiment_uid=
quota_uid=
pf=
live_pid=
kc() { kubectl --context kiri --namespace "$ns" --request-timeout=30s "$@"; }
bounded() { kubectl --context kiri --request-timeout=15s "$@"; }
run_id=$(openssl rand -hex 16)
create_uid() {
    bounded create "$@" --dry-run=client -o json >"$tmp/raw.json" || return 1
    jq -e --arg run "$run_id" --arg ns "$ns" --arg owner "$ns_uid" '
        .metadata.labels["conductor-proof-run"]=$run |
        if .kind=="ClusterRole" or .kind=="ClusterRoleBinding" then
            .metadata.ownerReferences=[{apiVersion:"v1",kind:"Namespace",name:$ns,uid:$owner}]
        elif .kind!="Namespace" then .metadata.namespace=$ns else . end
    ' "$tmp/raw.json" >"$tmp/owned.json" || return 1
    # Persist the intent before sending the request, including across signals
    # between command substitution and assignment in the parent shell.
    if [ "$1" != namespace ]; then
        require_namespace || return 1
    fi
    mv "$tmp/owned.json" "$tmp/pending.json" || return 1
    if uid=$(bounded create -f "$tmp/pending.json" -o jsonpath='{.metadata.uid}' 2>"$tmp/create.err") && [ -n "$uid" ]; then
        printf '%s\n' "$uid"
        return
    fi
    cat "$tmp/create.err" >&2
    # Only a definite rejection followed by confirmed absence clears intent.
    if grep -Eq '^Error from server \((Forbidden|Unauthorized|Invalid|BadRequest)\):' "$tmp/create.err" &&
        found=$(bounded get -f "$tmp/pending.json" --ignore-not-found -o name) &&
        [ -z "$found" ]; then
        rm "$tmp/pending.json"
        return 1
    fi
    # A label identifies candidates, not the original UID. Never adopt them.
    echo "Create unconfirmed for $ns ($1); check label conductor-proof-run=$run_id" >&2
    return 1
}
require_namespace() {
    bounded get namespace "$ns" -o json >"$tmp/ns.json" || return 1
    jq -e --arg uid "$ns_uid" --arg run "$run_id" '
        .metadata.uid==$uid and .metadata.deletionTimestamp==null and
        .metadata.labels["conductor-proof-run"]==$run' "$tmp/ns.json" >/dev/null ||
        { echo "Namespace ownership not confirmed: $ns" >&2; return 1; }
}
recover_pending() {
    [ -f "$tmp/pending.json" ] || return 0
    # Retain an uncertain namespace. A later GET cannot prove which UID
    # was originally created, even when a replacement copied all labels.
    bounded get -f "$tmp/pending.json" -o name >&2 || :
    echo "Unresolved creation in $ns: check conductor-proof-run=$run_id; retaining namespace" >&2
    return 1
}
# Arguments: creation UID, REST path, resource/name, wait seconds.
delete_owned() {
    [ -n "$1" ] || return 0
    until_time=$(( $(date +%s) + $4 ))
    sent=no
    while :; do
        if [ "$(date +%s)" -ge "$until_time" ]; then
            echo "Deletion not confirmed: $2" >&2
            return 1
        fi
        if ! current=$(bounded get "$3" -n "$ns" --ignore-not-found -o jsonpath='{.metadata.uid}'); then
            sleep 3
            continue
        fi
        [ -n "$current" ] || return 0
        [ "$current" = "$1" ] || { echo "UID changed: $2" >&2; return 1; }
        if [ "$sent" = no ]; then
            jq -nc --arg uid "$1" '{apiVersion:"v1",kind:"DeleteOptions",preconditions:{uid:$uid}}' >"$tmp/delete.json" || return 1
            if bounded delete --raw "$2" -f "$tmp/delete.json" >/dev/null; then
                sent=yes
            else
                sleep 3
            fi
            continue
        fi
        sleep 2
    done
}
disconnect() {
    if [ -n "$pf" ]; then
        kill "$pf" 2>/dev/null || :
        wait "$pf" 2>/dev/null || :
        pf=
    fi
}
remove_experiment() {
    delete_owned "$experiment_uid" "/apis/chaos-mesh.org/v1alpha1/namespaces/$ns/podchaos/conductor-once" podchaos.chaos-mesh.org/conductor-once 60 || return 1
    experiment_uid=
}
release_quota() {
    delete_owned "$quota_uid" "/api/v1/namespaces/$ns/resourcequotas/conductor-dr" resourcequota/conductor-dr 60 || return 1
    quota_uid=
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
    verify_isolated_rbac() {
        require_namespace || return 1
        for resource in "$@"; do
            case "$resource" in
                ClusterRole) expected_uid=$role_uid ;;
                ClusterRoleBinding) expected_uid=$binding_uid ;;
                *) return 1 ;;
            esac
            bounded get "$resource" "$ns" -o json >"$tmp/rbac.json" || return 1
            jq -se --arg kind "$resource" --arg uid "$expected_uid" --arg run "$run_id" \
                --arg ns "$ns" --arg owner "$ns_uid" '
                length==1 and (.[0] |
                    .apiVersion=="rbac.authorization.k8s.io/v1" and .kind==$kind and
                    $uid!="" and .metadata.uid==$uid and .metadata.name==$ns and
                    .metadata.deletionTimestamp==null and .metadata.labels["conductor-proof-run"]==$run and
                    .metadata.ownerReferences==[{apiVersion:"v1",kind:"Namespace",name:$ns,uid:$owner}] and
                    if $kind=="ClusterRole" then
                        .aggregationRule==null and
                        (.rules | map(.verbs |= sort))==[{apiGroups:["chaos-mesh.org"],
                            resources:["remoteclusters"],verbs:["get","list","watch"]}]
                    else
                        .roleRef=={apiGroup:"rbac.authorization.k8s.io",kind:"ClusterRole",name:$ns} and
                        .subjects==[{kind:"ServiceAccount",name:"chaos-local",namespace:$ns}]
                    end)
            ' "$tmp/rbac.json" >/dev/null ||
                { echo "Unexpected $resource: $ns" >&2; return 1; }
        done
    }

    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -keyout "$tmp/key" -out "$tmp/crt" -subj /CN=localhost 2>/dev/null
    kc create secret tls chaos-tls --cert="$tmp/crt" --key="$tmp/key"
    role_uid=$(create_uid clusterrole "$ns" --verb=get,list,watch --resource=remoteclusters.chaos-mesh.org) || return 1
    rm "$tmp/pending.json" || return 1
    verify_isolated_rbac ClusterRole || return 1
    binding_uid=$(create_uid clusterrolebinding "$ns" --clusterrole="$ns" --serviceaccount="$ns:chaos-local") || return 1
    rm "$tmp/pending.json" || return 1
    verify_isolated_rbac ClusterRole ClusterRoleBinding || return 1

    # Keep the final Pod document out of the namespaced setup until the last check.
    sed "s/NS_ID/$ns/g;s/VICTIM/$1/g;s/verbs: \[delete\]/verbs: [$2]/g" "$dir/chaos.yaml" >"$tmp/chaos.yaml" || return 1
    awk -v setup="$tmp/setup.yaml" -v pod="$tmp/controller.yaml" '
        /^---$/ {
            if (doc ~ /\nkind: Pod\n/) exit 1
            printf "%s%s", separator, doc > setup
            separator="---\n"; doc=""; next
        }
        { doc=doc $0 "\n" }
        END { if (doc !~ /^apiVersion: v1\nkind: Pod\n/) exit 1; printf "%s", doc > pod }
    ' "$tmp/chaos.yaml" || return 1
    kc create -f "$tmp/setup.yaml" || return 1
    verify_isolated_rbac ClusterRole ClusterRoleBinding || return 1
    kc create -f "$tmp/controller.yaml" || return 1
    for _ in $(seq 1 60); do
        if kc logs chaos-local 2>/dev/null | grep -q 'Starting workers.*podchaos-pipeline'; then break; fi
        sleep 2
    done
    kc logs chaos-local | grep 'Starting workers.*podchaos-pipeline'
}
cleanup() {
    rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [ -n "${live_pid:-}" ]; then
        kill "$live_pid" 2>/dev/null || :
        wait "$live_pid" 2>/dev/null || :
        live_pid=
    fi
    disconnect
    unresolved=no
    recover_pending || { unresolved=yes; rc=1; }
    release_quota || rc=1
    remove_experiment || rc=1
    rbac=/apis/rbac.authorization.k8s.io/v1
    delete_owned "$binding_uid" "$rbac/clusterrolebindings/$ns" "clusterrolebinding/$ns" 60 || rc=1
    delete_owned "$role_uid" "$rbac/clusterroles/$ns" "clusterrole/$ns" 60 || rc=1
    if [ -n "$ns_uid" ]; then
        if [ "$rc" != 0 ] && [ "$(bounded get namespace "$ns" -o jsonpath='{.metadata.uid}')" = "$ns_uid" ]; then
            bounded -n "$ns" get pods || :
            bounded -n "$ns" get events --field-selector type=Warning --sort-by=.lastTimestamp | tail -6 || :
            bounded -n "$ns" logs operator --tail=4 || :
            bounded -n "$ns" logs -l rhiza.mrchypark.dev/cluster-uid -c conductor --tail=4 || :
        fi
        # Do not bypass a failed child precondition through namespace deletion.
        if [ "$unresolved" = yes ] || [ -n "$quota_uid$experiment_uid" ] || ! require_namespace; then
            echo "Child cleanup unconfirmed; retaining namespace $ns" >&2
            rc=1
        else
            delete_owned "$ns_uid" "/api/v1/namespaces/$ns" "namespace/$ns" 480 || rc=1
        fi
    fi
    find "$tmp" -depth -delete
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' HUP INT TERM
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
# Operator and managed init containers share the runtime profile's OCI pin.
rhiza=$(jq -er '.InitImage | select(test("^[^@[:space:]]+@sha256:[a-f0-9]{64}$"))' "$dir/runtime.json")
verify_rhiza() {
    kc get pod operator -o json >"$tmp/operator.json"
    jq -er --arg pin "$rhiza" --slurpfile op "$tmp/operator.json" '
        def checked($spec; $statuses; $operator):
            if $spec.image != $pin then error("unexpected image: " + $spec.name) else
                [$statuses[]? | select(.name==$spec.name)] |
                if length != 1 then error("missing or duplicate status: " + $spec.name)
                elif (if $operator then .[0].ready==true and .[0].state.running!=null
                      else .[0].state.terminated.exitCode==0 end)
                then .[0].imageID | split("@") | last | sub("^[a-zA-Z0-9+.-]+://"; "")
                else error("not successfully started: " + $spec.name) end
            end;
        (($op[0] | select(.metadata.deletionTimestamp==null) |
            . as $pod | .spec.containers[] | select(.name=="operator") |
            checked(.; $pod.status.containerStatuses; true)) // error("operator absent")),
        ([.items[] | select(.metadata.deletionTimestamp==null)] |
            if length!=3 then error("expected three voters") else .[] end |
            . as $pod | if (.spec.initContainers | length)==0 then error("missing init: " + .metadata.name)
            else .spec.initContainers[] | checked(.; $pod.status.initContainerStatuses; false) end)
    ' "$1" >"$tmp/rhiza-ids"
    # Some runtimes report a platform manifest instead of the pinned index.
    while IFS= read -r actual; do
        [ "$actual" = "${rhiza##*@}" ] && continue
        if [ ! -f "$tmp/rhiza-index" ]; then
            docker buildx imagetools inspect --raw "$rhiza" >"$tmp/rhiza-index"
        fi
        jq -e --arg id "$actual" 'any(.manifests[]?;
            .platform.os=="linux" and .platform.architecture=="arm64" and .digest==$id)' \
            "$tmp/rhiza-index" >/dev/null || { echo "unexpected Rhiza imageID: $actual" >&2; exit 1; }
    done <"$tmp/rhiza-ids"
}
source_uid=
render() {
    if [ "$1" = cluster ] && [ "${KIRI_CHECK:-ha}" = live ]; then
        # Keep the production retention default out of this disposable live proof.
        sed '/^spec:$/a\
  provisionalRetentionSeconds: 90
/^              - name: CONDUCTOR_WORKER_ID$/i\
              - {name: CONDUCTOR_LIVE_HANDOFF, value: "true"}
' "$dir/cluster.yaml" >"$tmp/live-cluster.yaml"
        grep -q 'name: CONDUCTOR_LIVE_HANDOFF' "$tmp/live-cluster.yaml" || return 1
        set -- "$tmp/live-cluster.yaml"
    else
        set -- "$dir/$1.yaml"
    fi
    sed "s/NS_ID/$ns/g;s|IMAGE_REF|$image|g;s|RHIZA_IMAGE|$rhiza|g;s/SOURCE_UID/$source_uid/g" "$1"
}
archive=${1:-$tmp/image.tar}
if [ "$#" = 0 ]; then
    docker buildx build --builder kiri-build --platform linux/arm64 --provenance=false --build-arg GO_TAGS=s3 --output "type=oci,dest=$archive" .
fi
mkdir "$tmp/oci"
tar -xf "$archive" -C "$tmp/oci"
blobs=$tmp/oci/blobs/sha256
manifest=$blobs/$(jq -er '.manifests[0].digest|split(":")[1]' "$tmp/oci/index.json")
media=$(jq -er .mediaType "$manifest")
ns_uid=$(create_uid namespace "$ns")
rm "$tmp/pending.json"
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
digest=sha256:$(shasum -a 256 "$manifest" | awk '{print $1}')
image=127.0.0.1:$(kc get svc registry -o jsonpath='{.spec.ports[0].nodePort}')/conductor@$digest
echo "$image"
if [ "${KIRI_CHECK:-ha}" = live ]; then
    # Give Green a distinct runtime image ID without rebuilding any layers.
    blue_config_digest=$(jq -er '.config.digest | select(test("^sha256:[0-9a-f]{64}$"))' "$manifest")
    green_config=$tmp/green-config.json
    jq -e --arg run "$run_id" '.config.Labels["dev.mrchypark.conductor.live-run"]=$run' \
        "$blobs/${blue_config_digest#sha256:}" >"$green_config"
    green_config_digest=sha256:$(shasum -a 256 "$green_config" | awk '{print $1}')
    [ "$green_config_digest" != "$blue_config_digest" ] || { echo 'green config unchanged' >&2; exit 1; }
    http -D "$tmp/header" -X POST "$base/v2/conductor/blobs/uploads/"
    location=$(awk 'tolower($1)=="location:"{print $2}' "$tmp/header" | tr -d '\r')
    case "$location" in /v2/conductor/blobs/uploads/*) ;; *) exit 1;; esac
    case "$location" in *\?*) sep='&' ;; *) sep='?' ;; esac
    http -H 'Content-Type: application/octet-stream' -T "$green_config" \
        "$base$location${sep}digest=$green_config_digest"
    green_manifest=$tmp/green.json
    jq -e --arg pin "$green_config_digest" --argjson size "$(wc -c <"$green_config")" '
        select(.schemaVersion==2 and .mediaType=="application/vnd.oci.image.manifest.v1+json")
        | .config.digest=$pin | .config.size=$size
    ' "$manifest" >"$green_manifest"
    green_digest=sha256:$(shasum -a 256 "$green_manifest" | awk '{print $1}')
    [ "$green_digest" != "$digest" ] || { echo 'green digest unchanged' >&2; exit 1; }
    http -H "Content-Type: $media" -T "$green_manifest" "$base/v2/conductor/manifests/$ns-green"
    http -H "Accept: $media" -o "$tmp/green-readback" "$base/v2/conductor/manifests/$green_digest"
    cmp "$green_manifest" "$tmp/green-readback"
    green_image=${image%@*}@$green_digest
    echo "green: $green_image"
fi
disconnect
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
kc get pods -l "$selector" -o json >"$tmp/voters.json"
verify_rhiza "$tmp/voters.json"
jq -e --arg digest "$digest" '
    .items | length==3 and all(.[];
      (.status.containerStatuses[0].imageID | endswith($digest)) and
      any(.spec.containers[0].env[]; .name=="RHIZA_GENERATION_GUARD" and .value=="before-ack-v1") and
      any(.spec.containers[0].env[]; .name=="CONDUCTOR_WORKER_ID" and .valueFrom.fieldRef.fieldPath=="metadata.name"))' "$tmp/voters.json"
pods=$(jq -er '[.items[]|select(.status.containerStatuses[0].ready)|.metadata.name]|select(length==3)|.[]' "$tmp/voters.json")
endpoint=/v1/workspaces/ws-local/executions
workspace='X-Workspace-Id: ws-local'
submit() {
    id=$1
    expected=$2
    shift 2
    body=$(jq -nc --arg id "$id" '{execution_request_id:$id,workspace_id:"ws-local",handler:"payload.echo",handler_version:"1",operation:"echo",actor:{type:"service",id:"proof"},idempotency_key:$id,input:{marker:$id}}')
    if [ "$id" = after-restore ]; then
        kc exec registry -- wget -T 60 -S -O- --header "$workspace" --header 'Content-Type: application/json' \
            --header 'Prefer: respond-async' --post-data "$body" "$service_url" >"$tmp/response" 2>"$tmp/status" ||
            { cat "$tmp/status" >&2; exit 1; }
        code=$(awk '$1 ~ /^HTTP\// {print $2}' "$tmp/status")
    else
        code=$(curl --noproxy "*" --max-time 90 -sS -o "$tmp/response" -w '%{http_code}' -H "$workspace" -H 'Content-Type: application/json' "$@" --data "$body" "$base$endpoint") || { cat "$tmp/response"; exit 1; }
    fi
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
if [ "${KIRI_CHECK:-ha}" = live ]; then
    # Live profile Secrets are confined to this run's temporary Kiri namespace.
    case "$ns" in conductor-proof-*) ;; *) exit 1 ;; esac
    require_namespace
    kc create role live-profile --verb=create,get --resource=secrets
    require_namespace
    kc create rolebinding live-profile --role=live-profile --serviceaccount="$ns:operator"
    # Share verify_rhiza, the baseline state and the EXIT cleanup trap.
    # shellcheck source=/dev/null
    . ./scripts/kiri-live.sh
    exit 0
fi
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
    quota_uid=$(create_uid quota conductor-dr -n "$ns" --hard=pods=0)
    rm "$tmp/pending.json"
    kc wait --for=jsonpath='{.status.hard.pods}'=0 resourcequota/conductor-dr --timeout=60s
    source_state >"$tmp/original"
    jq -e --arg pods "$pods" --arg image "$image" '
        (keys == ($pods|split("\n")|sort)) and
        all(.[]; .live and .ready and .image==$image and (.container|length)>0)' "$tmp/original"
    test "$(service_target)" = "$source_uid"
    forward "$survivor" 8080
    http --retry 6 --retry-delay 2 --retry-max-time 45 "$base/readyz"
    experiment_uid=$(create_uid -f "$tmp/failure.yaml" -n "$ns")
    rm "$tmp/pending.json"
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
        if [ -n "$target" ] && [ "$((now - absent_since))" -gt "$grace" ]; then break; fi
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
    kc get pods -l "$target_selector" -o json >"$tmp/targets.json"
    verify_rhiza "$tmp/targets.json"
    restored=$(jq -er --arg image "$image" '[.items[] | select(.metadata.deletionTimestamp==null and
            .spec.containers[0].image==$image and .status.containerStatuses[0].ready and
            any(.spec.containers[0].env[]; .name=="RHIZA_GENERATION_GUARD" and .value=="before-ack-v1"))
            | .metadata.name] | select(length==3) | .[]' "$tmp/targets.json")
    for pod in $restored; do
        echo "restored reader: $pod"
        forward "$pod" 8080
        verify sync
        verify queued
    done
    # A Pod tunnel bypasses both EndpointSlice routing and the ClusterIP.
    disconnect
    for attempt in $(seq 1 60); do
        if kc get endpointslices -l kubernetes.io/service-name=conductor -o json >"$tmp/slices" &&
            jq -e --slurpfile targets "$tmp/targets.json" --arg pods "$restored" --arg uid "$service_uid" '
                (.items | length > 0 and all(.[]; any(.metadata.ownerReferences[]?; .uid==$uid))) and
                ([.items[].endpoints[] | select(.conditions.ready==true) |
                   [.targetRef.name,.targetRef.uid]] | unique) ==
                ([$targets[0].items[].metadata | select(.name as $n | $pods | split("\n") | index($n)) |
                   [.name,.uid]] | sort)' "$tmp/slices" >/dev/null; then break; fi
        [ "$attempt" -lt 60 ] || { echo 'Service endpoints did not converge' >&2; exit 1; }
        sleep 2
    done
    service_url="http://conductor:8080$endpoint"
    kc exec registry -- wget -T 15 -qO- --header "$workspace" "$service_url/exec_sync" >"$tmp/service-read"
    jq -e '.id=="exec_sync" and .status=="succeeded" and .output.marker=="sync"' "$tmp/service-read"
    submit after-restore 202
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
    source_state >"$tmp/current"
    check_survivor present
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
experiment_uid=$(create_uid -f "$tmp/kill.yaml" -n "$ns")
rm "$tmp/pending.json"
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
kc get pods -l "$selector" -o json >"$tmp/voters.json"
verify_rhiza "$tmp/voters.json"
replacement=$(jq -er --arg old "$pods" '[.items[]|select(.metadata.deletionTimestamp==null and .status.containerStatuses[0].ready)|.metadata.name] - ($old|split("\n")) | select(length==1) | .[0]' "$tmp/voters.json")
echo "replacement $victim -> $replacement"
forward "$replacement" 8080
verify sync
verify queued
verify recovered
