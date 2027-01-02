#!/bin/sh
# Sourced by kiri-ha.sh after baseline; its EXIT trap owns live_pid and cleanup.
# shellcheck disable=SC2154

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
    if [ "$live_method" = POST ]; then
        printf '{"id":"%s","start":%s,"finish":%s}\n' "$live_id" "$live_start" "$live_end" >>"$tmp/live-posts"
    fi
}

live_pair() {
    live_id=$1
    live_body=$(jq -nc --arg id "$live_id" '{execution_request_id:$id,workspace_id:"ws-local",
        handler:"payload.echo",handler_version:"1",operation:"echo",actor:{type:"service",id:"proof"},
        idempotency_key:$id,input:{marker:$id}}')
    live_request POST "$service_url" --header 'Content-Type: application/json' --post-data "$live_body"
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
    # Keep only the Kubernetes timestamp and operation, never the log payload.
    for live_old in $pods; do
        { kc logs "$live_old" -c conductor --timestamps 2>/dev/null || echo LOG_READ_FAILED; } |
            awk '
                /^LOG_READ_FAILED$/ {exit 1}
                /\/recovery\/(drain|handoff) end=[^ ]+ status=2[0-9][0-9]([^0-9]|$)/ {
                    print $1, ($0 ~ /\/recovery\/drain end=/ ? "drain" : "handoff")
                }' >>"$tmp/live-times" || { echo "cannot read Blue logs: $live_old" >&2; exit 1; }
    done
    jq -Rne --slurpfile posts "$tmp/live-posts" '
        # fromdateiso8601 accepts whole seconds only. Add the RFC3339 fraction back.
        [inputs | capture("^(?<sec>[^.Z]+)(?<frac>[.][0-9]+)?Z (?<op>drain|handoff)$") |
            {op, t:((.sec+"Z"|fromdateiso8601) + ("0"+(.frac // "")|tonumber))}] as $events |
        ($events | map(select(.op=="drain").t) | min) as $drain |
        ($events | map(select(.op=="handoff").t) | min) as $handoff |
        if $drain==null or $handoff==null or $drain >= $handoff then
            error("missing or unordered Blue drain/handoff timestamps")
        else
            first($posts[] | select((.id|test("^live-[0-9]+$")) and .start < $handoff and .finish > $drain)) //
                error("no live POST overlapped Blue drain/handoff")
            | {drain:$drain,handoff:$handoff,post:.}
        end' "$tmp/live-times"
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
          else . end
        | {name:.metadata.name,uid:.metadata.uid,generation:.status.authority.generation,
           recoveryHistoryEntries:($history|length)}' "$tmp/live-clusters" || {
        live_rc=$?
        # No matching CR yet at cutover, or no history yet at final verification.
        case $1:$live_rc in
            cutover:4|final:10) return 1 ;;
            final:4) echo 'missing active Green CR' >&2; exit 1 ;;
            *) exit 1 ;;
        esac
    }
}

live_green_ready() {
    kc get pods -l "$live_selector" -o json >"$tmp/green-voters.json" || exit 1
    kc get endpointslices -l kubernetes.io/service-name=conductor -o json >"$tmp/live-slices" || exit 1
    jq -e --arg image "$green_image" --arg digest "${green_image##*@}" --arg uid "$service_uid" \
        --slurpfile slices "$tmp/live-slices" --slurpfile blue "$tmp/voters.json" '
        [.items[] | select(.metadata.deletionTimestamp==null)] as $green |
        ($green|length)==3 and all($green[];
            (.metadata.uid as $id | all($blue[0].items[]; .metadata.uid!=$id)) and
            any(.spec.containers[]; .name=="conductor" and .image==$image) and
            any(.status.containerStatuses[]?; .name=="conductor" and .ready and (.imageID|endswith($digest)))) and
        all($slices[0].items[]; any(.metadata.ownerReferences[]?; .uid==$uid)) and
        ([$slices[0].items[].endpoints[]? | select(.conditions.ready==true) | .targetRef.uid] | unique)
            == ($green | map(.metadata.uid) | sort)' "$tmp/green-voters.json" >/dev/null
}

[ "${image##*@}" != "${green_image##*@}" ]
[ "$(service_target)" = "$source_uid" ]
live_ip=$(kc get svc conductor -o json | jq -er '.spec.clusterIP | select(length>0 and .!="None")')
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
verify_rhiza "$tmp/green-voters.json"
live_pods=$(jq -er '.items[] | select(.metadata.deletionTimestamp==null) | .metadata.name' "$tmp/green-voters.json")
for pod in $live_pods; do
    echo "green voter $pod"
    forward "$pod" 8080
    verify sync
    verify queued
    while IFS= read -r live_id; do
        verify "$live_id"
        http -H "$workspace" "$base$endpoint/exec_$live_id/events" -o "$tmp/live-events"
        jq -e --arg id "exec_$live_id" 'all(.[]; .execution_id==$id) and
            (map(.event_type)|sort)==["execution.requested","execution.started","execution.succeeded"]' \
            "$tmp/live-events" >/dev/null || { echo "unexpected events: $pod $live_id" >&2; exit 1; }
    done <"$tmp/live-ids"
    disconnect
done
live_final_generation=$(live_service)
[ "$live_final_generation" = "$live_generation" ] || { echo 'Service generation changed' >&2; exit 1; }
[ "$(jq -er '.spec.selector["rhiza.mrchypark.dev/cluster-uid"]' "$tmp/live-service")" = "$live_target" ]
live_no_handoff
live_overlap
for live_attempt in 1 2 3 4 5 6; do
    if live_cr_ready final; then break; fi
    [ "$live_attempt" -lt 6 ] || { echo 'missing successor recoveryHistory' >&2; exit 1; }
    sleep 1
done
echo "LiveBlueGreen: Service $service_uid $live_ip $source_uid/0 -> $live_target/$live_generation, $(wc -l <"$tmp/live-ids") writes on three voters"
exit 0
