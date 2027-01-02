#!/bin/sh
# Sourced by kiri-ha.sh after baseline; its EXIT trap owns live_pid and cleanup.
# shellcheck disable=SC2154

# Rhiza V1Alpha2GenesisDeploymentName: first ten SHA-256 bytes of the CR UID.
live_deployment_name() {
    live_hash=$(printf %s "$1" | shasum -a 256) || return 1
    printf 'rhiza-%.20s-g0\n' "$live_hash"
}

live_clock() {
    jq -nc 'now as $t | ($t|floor) as $s | [$s, (($t-$s)*1e9|floor)]'
}

live_resources() {
    live_began=$(live_clock) || exit 1
    kc get deployments.apps,poddisruptionbudgets.policy -o json >"$tmp/live-resources" || exit 1
    live_ended=$(live_clock) || exit 1
    jq -ec --arg ns "$ns" --arg source "$source_uid" --arg target "${live_target:-}" \
        --argjson crRead "${live_cr_read:-null}" \
        --argjson began "$live_began" --argjson ended "$live_ended" \
        --arg blueName "$live_blue_name" --arg greenName "${live_green_name:-}" --arg phase "$1" \
        --slurpfile clusters "$tmp/live-clusters" --slurpfile prior "$2" \
        -f scripts/kiri-live-retirement.jq "$tmp/live-resources" >"$tmp/live-$1.json" || {
        live_rc=$?
        if [ "$1:$live_rc" = cleaned:10 ]; then return 1; fi
        exit 1
    }
    cat "$tmp/live-$1.json" || exit 1
    if [ "$1" = cleaned ]; then
        jq -e '.blueAbsent==true' "$tmp/live-cleaned.json" >/dev/null && return 0
        # Carry the near-deadline observation into subsequent cleanup polls.
        jq -e '.retained' "$tmp/live-cleaned.json" >/dev/null || exit 1
        mv "$tmp/live-cleaned.json" "$2" || exit 1
        return 1
    fi
}

live_allow_retirement() {
    # No delete access to Green, other workloads or non-live runs.
    require_namespace
    kc create -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: live-retirement}
rules:
  - apiGroups: [apps]
    resources: [deployments]
    resourceNames: ["$live_blue_name"]
    verbs: [delete]
  - apiGroups: [policy]
    resources: [poddisruptionbudgets]
    resourceNames: ["$live_blue_name-pdb"]
    verbs: [delete]
EOF
    require_namespace
    kc create rolebinding live-retirement --role=live-retirement --serviceaccount="$ns:operator"
}

live_trigger() {
    # Keep the operator trigger isolated from the traffic and proof checks.
    live_patch=$(kc get rhizacluster conductor -o json |
        jq -ec --arg uid "$source_uid" --arg blue "$image" --arg green "$green_image" '
        select(.metadata.uid==$uid) |
        .spec.workload.podTemplate.spec.containers as $containers |
        select($containers[0].name=="conductor" and $containers[0].image==$blue) |
        [{op:"test",path:"/metadata/uid",value:$uid},
         {op:"test",path:"/spec/workload/podTemplate/spec/containers/0/image",value:$blue},
         (if .metadata.annotations==null then
            {op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},
            {op:"add",path:"/metadata/annotations",value:{}}
          else empty end),
         {op:"add",path:"/metadata/annotations/rhiza.mrchypark.dev~1upgrade-strategy",value:"LiveBlueGreen"},
         {op:"replace",path:"/spec/workload/podTemplate/spec/containers/0/image",value:$green}]')
    kc patch rhizacluster conductor --type=json -p "$live_patch"
}

live_request() {
    live_method=$1
    live_url=$2
    shift 2
    live_start=$(jq -n now)
    live_rc=0
    kc exec registry --request-timeout=130s -- wget -T 120 -S -O- --header "$workspace" "$@" "$live_url" \
        >"$tmp/live-response" 2>"$tmp/live-status" || live_rc=$?
    live_end=$(jq -n now)
    echo "$live_method $live_id elapsed_ms=$(jq -n --argjson start "$live_start" --argjson end "$live_end" '(($end-$start)*1000)|round')"
    # BusyBox ignores -t. Require one connection and one response; reject redirects.
    if [ "$live_rc" != 0 ] || ! awk '/Connecting to / {c++} $1 ~ /^HTTP\// {n++; code=$2}
        END {exit !(c==1 && n==1 && code==200)}' "$tmp/live-status"; then
        echo "$live_method $live_url failed" >&2
        cat "$tmp/live-status" >&2
        exit 1
    fi
    jq -e --arg id "$live_id" '.id==("exec_"+$id) and .status=="succeeded" and .output.marker==$id' \
        "$tmp/live-response" >/dev/null || { echo "$live_method $live_id invalid result" >&2; exit 1; }
}

live_pair() {
    live_id=$1
    live_body=$(jq -nc --arg id "$live_id" '{execution_request_id:$id,workspace_id:"ws-local",
        handler:"payload.echo",handler_version:"1",operation:"echo",actor:{type:"service",id:"proof"},
        idempotency_key:$id,input:{marker:$id}}')
    live_probe=$(openssl rand -hex 16)
    live_request POST "$service_url" --header 'Content-Type: application/json' \
        --header "X-Conductor-Handoff-Probe: $live_probe" --post-data "$live_body"
    live_hash=$(printf '%s' "$live_probe" | openssl dgst -sha256 -r)
    printf '%s exec_%s\n' "${live_hash%% *}" "$live_id" >>"$tmp/live-probes"
    live_request GET "$service_url/exec_$live_id"
    echo "$live_id" >>"$tmp/live-ids"
    echo "POST/GET $live_id HTTP 200"
}

live_traffic() {
    live_n=0
    while [ ! -f "$tmp/live-stop" ]; do
        live_n=$((live_n + 1))
        live_pair "live-$live_n"
    done
}

live_overlap() {
    # Serial POSTs must all succeed in live_request. Client elapsed time includes
    # exec setup/teardown; only the server can place receipt inside this window.
    : >"$tmp/live-times"
    for live_old in $pods; do
        { kc logs "$live_old" -c conductor 2>/dev/null || echo LOG_READ_FAILED; } |
            LC_ALL=C awk -v pod="$live_old" '
                # Pad UTC fractions for exact lexical comparison down to 1 ns.
                function stamp(field, t, frac) {
                    t = substr(field, index(field, "=") + 1)
                    if (t !~ /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,9})?Z$/) return ""
                    frac = substr(t, 21)
                    sub(/Z$/, "", frac)
                    return substr(t, 1, 19) "." substr(frac "000000000", 1, 9) "Z"
                }
                FILENAME != "-" {success[$1] = $2; next}
                /^LOG_READ_FAILED$/ {exit 1}
                /(^|[[:space:]])\/recovery\/(drain|drain-abort) / {
                    drain = received = start = ""
                    if (NF >= 3 && $(NF-2)=="/recovery/drain" && $(NF-1) ~ /^end=/ && $NF ~ /^status=2[0-9][0-9]$/)
                        drain = stamp($(NF-1))
                    next
                }
                drain && /(^|[[:space:]])handoff execution probe=[0-9a-f]{64} received=[^ ]+$/ {
                    hash = substr($(NF-1), 7)
                    t = stamp($NF)
                    if (hash in success && t > drain && (!received || t < received)) {
                        received = t
                        id = success[hash]
                    }
                    next
                }
                /(^|[[:space:]])\/recovery\/handoff start=/ {
                    start = stamp($NF)
                    if (!received || start <= received || $NF !~ /^start=/) start = ""
                    window = drain " " received " " start " " id
                    # Consume this window even if the handoff fails or retries.
                    drain = received = ""
                    next
                }
                /(^|[[:space:]])\/recovery\/handoff end=/ {
                    finish = stamp($(NF-1))
                    if (start && finish >= start && $(NF-1) ~ /^end=/ && $NF ~ /^status=2[0-9][0-9]$/)
                        print pod, window, finish
                    drain = received = start = ""
                }' "$tmp/live-probes" - >>"$tmp/live-times" || { echo "cannot read Blue logs: $live_old" >&2; exit 1; }
    done
    jq -Rne 'first(inputs | split(" ") |
        {pod:.[0], drain:.[1], received:.[2], handoff_start:.[3], execution_id:.[4], handoff_end:.[5]}) //
        error("no Blue Pod received a POST between successful drain and handoff start with successful handoff")' "$tmp/live-times"
}

live_service() {
    kc get svc conductor -o json >"$tmp/live-service" || exit 1
    jq -er --arg uid "$service_uid" --arg ip "$live_ip" '
        select(.metadata.uid==$uid and .spec.clusterIP==$ip and .metadata.deletionTimestamp==null)
        | .spec.selector | select(.["rhiza.mrchypark.dev/cluster-uid"] | length>0)
        | .["rhiza.mrchypark.dev/generation"]
        | if .=="0" then . else error("Service selector generation must be 0") end' "$tmp/live-service"
}

live_no_handoff() {
    kc get configmaps -o json | jq -e 'all(.items[]; .metadata.name!="conductor-handoff")' >/dev/null ||
        { echo 'cannot confirm absence of handoff ConfigMap' >&2; exit 1; }
}

live_cr_ready() {
    kc get rhizaclusters -o json >"$tmp/live-clusters" || exit 1
    live_cr_read=$(live_clock) || exit 1
    jq -e --arg source "$source_uid" --arg target "$live_target" --arg generation "$live_generation" \
        --arg image "$green_image" --arg phase "$1" '
        def nonblank: type=="string" and test("\\S");
        def utc:
            type=="string" and test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+]00:00)\\z") and
            (.[0:19]+"Z" | try (. == (fromdateiso8601 | todateiso8601)) catch false);
        [.items[] | select(.metadata.uid==$source)] as $blue
        | .items[] | select(.metadata.uid==$target and .metadata.deletionTimestamp==null)
        | if (.status.authority.generation|tostring)!=$generation then error("Green CR generation mismatch")
          elif .spec.workload.podTemplate.spec.containers[0].image!=$image then error("Green CR image mismatch")
          else . end
        | .status.recoveryHistory as $history
        | if $history==null or $history==[] then
            if $phase=="final" then "" | halt_error(10) else . end
          elif ($history|type)!="array" or ($history|length)!=1 or ($history[0]|type)!="object" then
            error("expected exactly one successor recoveryHistory entry")
          elif $history[0].sourceUID!=$source then error("history sourceUID mismatch")
          elif $history[0].targetUID!=$target then error("history targetUID mismatch")
          elif $history[0].planned!=true then error("history planned must be true")
          elif ($blue|length)!=1 then error("expected exactly one Blue CR")
          elif ($history[0].operationID|nonblank|not) or
               $history[0].operationID!=$blue[0].status.authority.transition.operationID then
            error("history operationID missing or mismatched with Blue transition")
          elif ($history[0].anchor|nonblank|not) or
               $history[0].anchor!=.status.authority.evidence.Anchor then
            error("history anchor missing or mismatched with Green evidence.Anchor")
          elif ($history[0].completedAt|utc|not) then error("history completedAt must be a UTC timestamp")
          elif $phase=="final" and ($blue[0].status.retired|not) then "" | halt_error(10)
          else . end
        | {name:.metadata.name,uid:.metadata.uid,generation:.status.authority.generation,
           recoveryHistoryEntries:($history|length)}' "$tmp/live-clusters" || {
        live_rc=$?
        # History and Blue retirement can lag behind cutover.
        case $1:$live_rc in
            cutover:4|final:10) return 1 ;;
            final:4) echo 'missing active Green CR' >&2; exit 1 ;;
            *) exit 1 ;;
        esac
    }
}

live_green_ready() {
    live_green_file=${1:-"$tmp/green-voters.json"}
    kc get pods -l "$live_selector" -o json >"$live_green_file" || exit 1
    kc get endpointslices -l kubernetes.io/service-name=conductor -o json >"$tmp/live-slices" || exit 1
    jq -e --arg image "$green_image" --arg digest "${green_image##*@}" --arg uid "$service_uid" \
        --slurpfile slices "$tmp/live-slices" --slurpfile blue "$tmp/voters.json" '
        [.items[] | select(.metadata.deletionTimestamp==null)] as $green |
        ($green|length)==3 and ($green | map(.metadata.uid) | unique | length)==3 and all($green[];
            (.metadata.uid | type=="string" and length>0) and
            any(.status.conditions[]?; .type=="Ready" and .status=="True") and
            (.metadata.uid as $id | all($blue[0].items[]; .metadata.uid!=$id)) and
            any(.spec.containers[]; .name=="conductor" and .image==$image) and
            any(.status.containerStatuses[]?; .name=="conductor" and .ready and (.imageID|endswith($digest)))) and
        all($slices[0].items[]; .metadata.deletionTimestamp==null and any(.metadata.ownerReferences[]?; .uid==$uid)) and
        ([$slices[0].items[].endpoints[]? | select(.conditions.ready==true) | .targetRef.uid] | unique)
            == ($green | map(.metadata.uid) | sort)' "$live_green_file" >/dev/null
}

[ "${image##*@}" != "${green_image##*@}" ]
[ "$(service_target)" = "$source_uid" ]
live_blue_name=$(live_deployment_name "$source_uid")
kc get rhizaclusters -o json >"$tmp/live-clusters"
live_resources before /dev/null
live_allow_retirement
kc get svc conductor -o json >"$tmp/live-service-before" || exit 1
live_ip=$(jq -er '.spec.clusterIP | select(length>0 and .!="None")' "$tmp/live-service-before")
service_url="http://conductor:8080$endpoint"
live_no_handoff
live_pair live-before
live_traffic &
live_pid=$!
while ! grep -qx live-1 "$tmp/live-ids"; do
    kill -0 "$live_pid" 2>/dev/null || { echo 'first live pair failed' >&2; exit 1; }
    sleep 0.1
done
live_trigger
for live_try in $(seq 1 240); do
    kill -0 "$live_pid" || { echo 'live traffic stopped' >&2; exit 1; }
    live_generation=$(live_service)
    live_target=$(jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"]' "$tmp/live-service")
    if [ "$live_target" != "$source_uid" ]; then
        live_selector=$(jq -er '.spec.selector | to_entries | map(.key+"="+.value) | join(",")' "$tmp/live-service")
        if live_green_ready && live_cr_ready cutover; then break; fi
    fi
    [ "$live_try" -lt 240 ] || { echo 'green voters, Service or active CR not ready' >&2; exit 1; }
    sleep 2
done
# Prove forwarding through the original Blue Pod after Service cutover.
live_blue=$(jq -er '.items[0].metadata.name' "$tmp/voters.json")
forward "$live_blue" 8080
kc get pod "$live_blue" -o json | jq -e --slurpfile blue "$tmp/voters.json" \
    '.metadata.uid==$blue[0].items[0].metadata.uid' >/dev/null
submit live-blue 200 --max-time 120
disconnect
: >"$tmp/live-stop"
wait "$live_pid"
live_pid=
echo live-blue >>"$tmp/live-ids"
live_pair live-after
live_overlap
live_green_name=$(live_deployment_name "$live_target")
live_attempt=0
while :; do
    live_attempt=$((live_attempt+1))
    if live_cr_ready final; then break; fi
    [ "$live_attempt" -lt 60 ] || { echo 'missing successor recoveryHistory or Blue status.retired' >&2; exit 1; }
    sleep 1
done
live_resources retired "$tmp/live-before.json"
# Confirm both objects disappeared, not merely that DELETE was accepted.
live_attempt=0
while :; do
    live_attempt=$((live_attempt+1))
    live_cr_ready final || { echo 'lost retirement evidence' >&2; exit 1; }
    if live_resources cleaned "$tmp/live-retired.json"; then break; fi
    [ "$live_attempt" -lt 180 ] || { echo 'Blue Deployment/PDB cleanup not confirmed' >&2; exit 1; }
    sleep 1
done
verify_rhiza "$tmp/green-voters.json"
live_pods=$(jq -er '.items[] | select(.metadata.deletionTimestamp==null) | .metadata.name' "$tmp/green-voters.json")
printf "%s\n" sync queued >"$tmp/readback-ids"
cat "$tmp/live-ids" >>"$tmp/readback-ids"
for pod in $live_pods; do
    echo "green voter $pod"
    forward "$pod" 8080
    while IFS= read -r live_id; do
        verify "$live_id"
        http -H "$workspace" "$base$endpoint/exec_$live_id/events" -o "$tmp/live-events"
        jq -e --arg id "exec_$live_id" 'all(.[]; .execution_id==$id) and
            (map(.event_type)|sort)==["execution.requested","execution.started","execution.succeeded"]' \
            "$tmp/live-events" >/dev/null || { echo "unexpected events: $pod $live_id" >&2; exit 1; }
    done <"$tmp/readback-ids"
    disconnect
done
live_no_handoff
live_final_generation=$(live_service)
[ "$live_final_generation" = "$live_generation" ] || { echo 'Service generation changed' >&2; exit 1; }
[ "$(jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"]' "$tmp/live-service")" = "$live_target" ]
mv "$tmp/live-cleaned.json" "$tmp/live-confirmed.json" || exit 1
live_cr_ready final || { echo "lost retirement evidence after readback" >&2; exit 1; }
live_resources cleaned "$tmp/live-confirmed.json" || { echo "lost cleanup evidence after readback" >&2; exit 1; }
jq -e --arg source "$source_uid" --arg target "$live_target" --arg uid "$service_uid" \
    --slurpfile before "$tmp/live-service-before" --slurpfile svc "$tmp/live-service" '
    def ann($key): .metadata.annotations["rhiza.mrchypark.dev/"+$key];
    def hex64: type=="string" and test("^[0-9a-f]{64}\\z");
    def changed($key): ($svc[0]|ann($key)) as $v | ($v|hex64) and $v!=($before[0]|ann($key));
    def utc:
        type=="string" and test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+]00:00)\\z") and
        (.[0:19]+"Z" | try (. == (fromdateiso8601 | todateiso8601)) catch false);
    (.items[] | select(.metadata.uid==$source)) as $blue
    | (.items[] | select(.metadata.uid==$target)) as $green
    | ($green | ann("recovery-source")) as $id
    | $blue.status.authority.transition as $t
    | $before[0].metadata.uid==$uid and $svc[0].metadata.uid==$uid and changed("recovery-cutover") and
      (if $svc[0].metadata.annotations | has("rhiza.mrchypark.dev/recovery-source")
       then ($svc[0]|ann("recovery-source"))==$source else changed("embedded-guard-armed") end) and
      ($id|hex64) and ($green|ann("recovery-parent"))==$blue.metadata.name and
      ($green|ann("recovery-parent-uid"))==$source and
      $green.metadata.name==("rhiza-dr-"+$id[:40]) and
      $green.spec.runtimeProfileRef.name==("rhiza-profile-"+$id[:40]) and
      $t.serviceUID==$uid and $t.targetClusterUID==$target and
      ($t.targetAssignment | type=="string" and test("\\S")) and
      $t.targetAssignment==$green.status.applicationInit.plan.assignmentID and
      $blue.status.retired.successorUID==$target and ($blue.status.retired.retiredAt|utc)
' "$tmp/live-clusters" >/dev/null || { echo 'invalid Service or Blue/Green cutover evidence' >&2; exit 1; }
live_green_ready "$tmp/green-final.json" || { echo 'final Green Pods or endpoints not ready' >&2; exit 1; }
jq -e --slurpfile verified "$tmp/green-voters.json" '
    def voters: [.items[] | select(.metadata.deletionTimestamp==null) | .metadata.uid] | sort;
    voters == ($verified[0] | voters)' "$tmp/green-final.json" >/dev/null ||
    { echo 'Green voter UIDs changed since result verification' >&2; exit 1; }
echo "LiveBlueGreen: Service $service_uid $live_ip $source_uid/0 -> $live_target/$live_generation, $(wc -l <"$tmp/readback-ids") writes on three voters"
exit 0
