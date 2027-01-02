#!/bin/sh
set -eu

filter=$(dirname "$0")/kiri-live-retirement.jq
fixture=$(jq -nc '
    def cluster($id; $name):
        {apiVersion:"rhiza.mrchypark.dev/v1alpha2", kind:"RhizaCluster",
         metadata:{namespace:"test", name:$name, uid:$id},
         spec:{provisionalRetentionSeconds:90},
         status:{applicationInit:{plan:{deploymentUID:($id+"-dep")}}}};
    def owner:
        {apiVersion, kind, name:.metadata.name, uid:.metadata.uid, controller:true};
    def pair($cr):
        $cr.metadata.uid as $id |
        {"rhiza.mrchypark.dev/cluster-uid":$id, "rhiza.mrchypark.dev/generation":"0"} as $labels |
        {apiVersion:"apps/v1", kind:"Deployment",
         metadata:{namespace:"test", name:$id, uid:($id+"-dep"), ownerReferences:[($cr|owner)]},
         spec:{replicas:3}, status:{readyReplicas:3}} as $dep |
        [$dep, {apiVersion:"policy/v1", kind:"PodDisruptionBudget",
                metadata:{namespace:"test", name:($id+"-pdb"), uid:($id+"-budget"),
                          labels:$labels, ownerReferences:[($dep|owner)]},
                spec:{selector:{matchLabels:$labels}, maxUnavailable:1}}];
    cluster("blue";"conductor") as $blue | cluster("green";"successor") as $green |
    {clusters:[{items:[$blue,$green]}], blue:pair($blue), green:pair($green)}
')

# Match the one-document arrays supplied by --slurpfile in kiri-live.sh.
validate() {
    jq -ec --arg ns test --arg source blue --arg target green \
        --arg blueName blue --arg greenName green --arg phase "$1" \
        --argjson crRead "$cr_read" --argjson began "$began" --argjson ended "$ended" \
        --argjson clusters "$clusters" --argjson prior "$prior" -f "$filter" <<EOF_JSON
$2
EOF_JSON
}

observe() {
    began="[$((1767225600 + $1)),${3:-0}]"
    cr_read=$began
    ended="[$((1767225600 + $2)),${4:-0}]"
}
observe 0 1
clusters=$(printf '%s\n' "$fixture" | jq -c '.clusters')
prior='[]'
blue=$(printf '%s\n' "$fixture" | jq -c '{items:.blue}')
both=$(printf '%s\n' "$fixture" | jq -c '{items:(.blue+.green)}')
green=$(printf '%s\n' "$fixture" | jq -c '{items:.green}')
before=$(validate before "$blue")
prior="[$before]"
clusters=$(printf '%s\n' "$clusters" | jq -c '.[0].items[0].status.retired =
    {successorUID:"green", retiredAt:"2026-01-01T00:00:00Z", deploymentCleaned:false}')
retired=$(validate retired "$both")
prior="[$retired]"
pending=$clusters
observe 85 86
scaled_blue=$(printf '%s\n' "$both" | jq -c '.items[0] |= (.spec.replicas=0 | .status.readyReplicas=0)')
retained=$(validate cleaned "$scaled_blue")
printf '%s\n' "$retained" | jq -e '.retained != null and .blueAbsent==null' >/dev/null
prior="[$retained]"
observe 90 91
clusters=$(printf '%s\n' "$clusters" | jq -c '.[0].items[0].status.retired +=
    {deploymentCleaned:true, cleanedAt:"2026-01-01T00:01:30Z"}')
cleaned=$(validate cleaned "$green")
printf '%s\n' "$cleaned" | jq -e --argjson saved "$retired" '
    .blueAbsent == true and .green == $saved.green and
    .green.deployment.uid == "green-dep" and .green.pdb.uid == "green-budget"
' >/dev/null
printf 'ok: before -> retired -> cleaned\n'

# Check the diagnostic too: an unrelated jq error must not pass a negative case.
reject() {
    resources=$(printf '%s\n' "$both" | jq -ec "$2")
    rc=0
    result=$(validate cleaned "$resources" 2>&1) || rc=$?
    case "$rc:$result" in
        "$3:"*"$4"*) printf 'ok: %s (exit %s)\n' "$1" "$rc" ;;
        *) printf 'FAIL: %s: exit %s: %s\n' "$1" "$rc" "$result" >&2; exit 1 ;;
    esac
}

# Input order: Blue Deployment, Blue PDB, Green Deployment, Green PDB.
reject 'Green not ready' '.items[2].status.readyReplicas=2' 5 'Green Deployment not ready'
reject 'remaining Blue PDB' 'del(.items[0])' 10 'waiting for Blue cleanup: blue-pdb'
reject 'renamed Blue PDB identified by UID alone' '
    .items[1].metadata.name = "renamed" |
    del(.items[1].metadata.labels, .items[1].metadata.ownerReferences) |
    del(.items[0])' 5 'unexpected replacement Blue resource'
reject 'same name, new Blue PDB UID' '
    .items[1].metadata.uid = "replacement" | del(.items[0])' 5 'unexpected replacement Blue resource'
reject 'replaced Green PDB' '
    .items |= .[2:] | .items[1].metadata.uid = "replacement"' 5 'Green or retirement changed'
reject 'wrong Green Deployment owner' '
    .items |= .[2:] | .items[0].metadata.ownerReferences[0].uid = "other"' 5 'Deployment owner or assignment mismatch green'
reject 'wrong Green PDB owner' '
    .items |= .[2:] | .items[1].metadata.ownerReferences[0].uid = "other"' 5 'invalid managed PDB green'
reject 'missing Green Deployment' '.items |= .[3:]' 5 'expected Deployment green'
reject 'missing Green PDB' '.items |= .[2:3]' 5 'expected PDB green'

absent='.items |= .[2:]'
complete=$clusters
prior="[$cleaned]"
observe 100 101
validate cleaned "$green" | jq -e --argjson first "$cleaned" '.==$first' >/dev/null
clusters=$(printf '%s\n' "$complete" | jq -c '.[0].items[0].status.retired.cleanedAt="2026-01-01T00:01:31Z"')
reject 'cleanedAt changed after readback' "$absent" 5 'Blue cleanedAt changed'
clusters=$(printf '%s\n' "$complete" | jq -c '.[0].items[0].status.retired.retiredAt="2025-12-31T23:59:59Z"')
reject 'retiredAt changed after readback' "$absent" 5 'Green or retirement changed'
clusters=$complete
reject 'Blue returned after readback' '.' 10 'waiting for Blue cleanup'
prior="[$retained]"
observe 86 94
clusters=$(printf '%s\n' "$complete" | jq -c '.[0].items[0].status.retired.cleanedAt="2026-01-01T00:01:33Z"')
reject 'CR at 86s, resources 86-94s, cleanedAt 93s' "$absent" 5 'future Blue cleanedAt'
observe 91 94
for stamp in 33Z 33.000000001+00:00 60Z 32.999999999Z; do
    clusters=$(printf '%s\n' "$complete" | jq -c --arg stamp "$stamp" '
        .[0].items[0].status.retired.cleanedAt=("2026-01-01T00:01:"+$stamp)')
    case $stamp in
        60Z) reject 'invalid UTC second 60' "$absent" 5 'invalid UTC timestamp' ;;
        32.*) validate cleaned "$green" | jq -e '.blueAbsent' >/dev/null
              printf 'ok: skew just under 2s\n' ;;
        *) reject "future cleanedAt 00:01:$stamp" "$absent" 5 'future Blue cleanedAt' ;;
    esac
done
clusters=$pending
observe 89 89 0 999999999
reject 'early Deployment disappearance despite pending status' 'del(.items[0])' 5 'Blue missing or terminating'
reject 'early PDB disappearance' 'del(.items[1])' 5 'Blue missing or terminating'
reject 'early Blue disappearance' "$absent" 5 'Blue missing or terminating'
for i in 0 1; do
    reject "early termination $i" ".items[$i].metadata.deletionTimestamp = \"2026-01-01T00:01:29Z\"" 5 'Blue missing or terminating'
done
observe 89 90
reject 'read crosses deadline, status pending' "$absent" 10 'waiting for Blue cleanup'
clusters=$complete
validate cleaned "$green" | jq -e '.blueAbsent' >/dev/null
prior="[$retired]"
reject 'late status without retention evidence' "$absent" 5 'missing Blue retention observation'
observe 85 86
for status in true null; do
    clusters=$(printf '%s\n' "$pending" | jq -c --argjson status "$status" '
        .[0].items[0].status.retired.deploymentCleaned=$status')
    reject "premature status $status/null" '.' 5 'invalid Blue cleanup status'
done
clusters=$(printf '%s\n' "$complete" | jq -c '.[0].items[0].status.retired.deploymentCleaned=false')
reject 'premature cleanedAt with false status' '.' 5 'invalid Blue cleanup status'
clusters=$pending
observe 84 85 999999999
reject 'read started before 85s' '.' 10 'waiting for Blue cleanup'
observe 89 90
reject 'straddling read cannot prove retention' '.' 5 'missing Blue retention observation'

clusters=$(printf '%s\n' "$pending" | jq -c '
    .[0].items[0].status.retired.retiredAt="2026-01-01T00:00:00.999999999+00:00"')
prior="[$before]"
retired=$(validate retired "$both")
prior="[$retired]"
observe 86 87
retained=$(validate cleaned "$both")
prior="[$retained]"
observe 91 92
for fraction in 000999999 999999998 999999999; do
    clusters=$(printf '%s\n' "$clusters" | jq -c --arg f "$fraction" '
        .[0].items[0].status.retired += {deploymentCleaned:true, cleanedAt:("2026-01-01T00:01:30."+$f+"Z")}')
    case $fraction in
        000999999) reject '89.001s' "$absent" 5 'early Blue cleanedAt' ;;
        999999998) reject '89.999999999s' "$absent" 5 'early Blue cleanedAt' ;;
        999999999) validate cleaned "$green" | jq -e '.blueAbsent' >/dev/null ;;
    esac
done
clusters=$(printf '%s\n' "$clusters" | jq -c '.[0].items[0].status.retired.cleanedAt |= sub("Z$";"+00:00")')
validate cleaned "$green" | jq -e '.blueAbsent' >/dev/null
printf 'ok: exact 90s with Z and +00:00\n'
