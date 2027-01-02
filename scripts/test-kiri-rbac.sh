#!/bin/sh
# Run only start_isolated with offline fixtures; never source the HA entry point.
set -eu
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
export dir=deploy/kiri ns=proof ns_uid='ns-id' run_id='test'
sed -n '/^start_isolated() {$/,/^}$/p' scripts/kiri-ha.sh >"$tmp/start"
# shellcheck source=/dev/null
. "$tmp/start"

kubectl() { exit 99; }
openssl() { :; }
require_namespace() { :; }
create_uid() {
    : >"$tmp/pending.json"
    echo "$1" >>"$tmp/events"
    echo "$1-id"
}
kc() {
    case "$1:$2" in
        create:secret) : ;;
        create:-f)
            if grep -qx 'kind: Pod' "$3"; then
                echo pod >>"$tmp/events"
                grep -qx '  serviceAccountName: chaos-local' "$3"
            else
                echo setup >>"$tmp/events"
                test "$(grep -c '^kind: ' "$3")" = 3 && grep -q 'resourceNames: \[victim\]' "$3"
            fi ;;
        logs:chaos-local) echo 'Starting workers podchaos-pipeline' ;;
        *) return 1 ;;
    esac
}
bounded() {
    [ "$*" = "get $2 proof -o json" ] || return 1
    case "$2" in
        ClusterRole) object=role ;;
        ClusterRoleBinding) object=binding ;;
        *) return 1 ;;
    esac
    echo "$object" >>"$tmp/events"
    if [ "$(grep -c "^$object$" "$tmp/events")" = "$iteration" ] && [ "$object" = "$target" ]; then
        [ "$mutation" != timeout ] || return 124
        jq "$mutation" "$tmp/$object"
    else
        cat "$tmp/$object"
    fi
}
cat >"$tmp/role" <<'JSON'
{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole",
 "metadata":{"name":"proof","uid":"clusterrole-id","labels":{"conductor-proof-run":"test"},
 "ownerReferences":[{"apiVersion":"v1","kind":"Namespace","name":"proof","uid":"ns-id"}]},
 "rules":[{"verbs":["watch","list","get"],"resources":["remoteclusters"],"apiGroups":["chaos-mesh.org"]}]}
JSON
jq 'del(.rules) | .kind="ClusterRoleBinding" | .metadata.uid="clusterrolebinding-id" |
    .roleRef={apiGroup:"rbac.authorization.k8s.io",kind:"ClusterRole",name:"proof"} |
    .subjects=[{kind:"ServiceAccount",namespace:"proof",name:"chaos-local"}]' "$tmp/role" >"$tmp/binding"

check() {
    target=$1 iteration=$2 mutation=$3
    : >"$tmp/events"
    result=0
    (start_isolated victim delete) >"$tmp/log" 2>&1 || result=$?
    events=$(paste -sd ' ' "$tmp/events")
    case "$target:$iteration" in
        none:0) expected="$final pod"; code=0 ;;
        role:1) expected='clusterrole role'; code=1 ;;
        role:2) expected="${post% binding}"; code=1 ;;
        binding:1) expected=$post; code=1 ;;
        role:3) expected="${final% binding}"; code=1 ;;
        binding:2) expected=$final; code=1 ;;
    esac
    if [ "$result" != "$code" ] || [ "$events" != "$expected" ]; then
        cat "$tmp/log" >&2
        echo "FAIL $*: $result ($events), expected $code ($expected)" >&2
        exit 1
    fi
}
post='clusterrole role clusterrolebinding role binding'
final="$post setup role binding"
check none 0 .
for step in 1 2 3; do check role "$step" '.metadata.uid="replacement"'; done
for step in 1 2; do check binding "$step" '.metadata.uid="replacement"'; done
for kind in role binding; do
    check "$kind" 1 '.metadata.labels={}'
    check "$kind" 1 '.metadata.ownerReferences[0].uid="other"'
    check "$kind" 1 '.metadata.deletionTimestamp="now"'
    check "$kind" 1 timeout
done
check role 1 '.rules[0].verbs+=["delete"]'
check role 1 '.rules[0].resources+=["secrets"]'
check role 1 '.rules+=.rules'
check role 1 '.aggregationRule={}'
check binding 1 '.roleRef.name="other"'
check binding 1 '.subjects[0].namespace="other"'
check binding 1 '.subjects[0].name="other"'
check binding 1 '.subjects+=.subjects'
echo 'PASS: isolated RBAC checks (offline)'
