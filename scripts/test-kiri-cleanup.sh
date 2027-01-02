#!/bin/sh
# Exercise the real EXIT handler with no Kubernetes client or cluster.
set -eu
cd "$(dirname "$0")"
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
trap 'exit 1' HUP INT TERM

cat >"$root/run" <<'SH'
set -eu
root=$1
scenario=$2
ns=mock
tmp=$root/work
mkdir "$tmp"
pf=
kubectl() {
    case " $* " in
        *' --request-timeout=30s get timeout ') return 124 ;;
        *' --request-timeout=15s '*) ;;
        *) echo "missing timeout: $*" >>"$root/errors"; return 1 ;;
    esac
    while [ "$1" != get ] && [ "$1" != delete ] && [ "$1" != logs ]; do shift; done
    case "$1:$2" in
        get:namespace) echo ns-uid; return ;;
        get:pods|get:events|logs:*) return 0 ;;
        delete:--raw) resource=$3 ;;
        get:*) resource=$2 ;;
        *) echo "unexpected: $*" >>"$root/errors"; return 1 ;;
    esac
    case "$resource" in
        */resourcequotas/conductor-dr|resourcequota/conductor-dr) key=quota ;;
        */podchaos/conductor-once|podchaos.chaos-mesh.org/conductor-once) key=experiment ;;
        */clusterrolebindings/mock|clusterrolebinding/mock) key=binding ;;
        */clusterroles/mock|clusterrole/mock) key=role ;;
        /api/v1/namespaces/mock|namespace/mock) key=ns ;;
        *) echo "unexpected: $resource" >>"$root/errors"; return 1 ;;
    esac
    if [ "$1" = get ]; then
        if [ -f "$root/$key" ]; then
            echo "$key" >>"$root/confirmed"
        elif [ "$scenario" = replaced ] || [ "$scenario" = "$key" ]; then
            echo "other-$key"
        else
            echo "$key-uid"
        fi
        return 0
    fi
    echo "$key" >>"$root/deletes"
    [ "$4" = -f ] && jq -e --arg uid "$key-uid" '
        .apiVersion=="v1" and .kind=="DeleteOptions" and .preconditions.uid==$uid
    ' "$5" >/dev/null || return 1
    touch "$root/$key"
}
ns_uid='ns-uid'
role_uid=role-uid
binding_uid=binding-uid
quota_uid=quota-uid
experiment_uid=experiment-uid
SH
sed -n '/^kc() {/p; /^bounded() {/p
    /^delete_owned() {/,/^service_target() {/ { /^service_target() {/!p; }
    /^cleanup() {/,/^trap cleanup EXIT$/p' kiri-ha.sh >>"$root/run"
grep -qx 'trap cleanup EXIT' "$root/run"
echo 'kc get timeout' >>"$root/run"

for scenario in timeout replaced ns; do
    run=$root/$scenario
    mkdir "$run"
    status=0
    sh "$root/run" "$run" "$scenario" 2>"$run/stderr" || status=$?
    if [ -s "$run/errors" ]; then cat "$run/errors" >&2; exit 1; fi
    test ! -d "$run/work"
    if [ "$scenario" = timeout ]; then
        test "$status" = 124
        printf '%s\n' binding experiment ns quota role >"$run/expected"
        sort "$run/deletes" | diff "$run/expected" -
        sort "$run/confirmed" | diff "$run/expected" -
    else
        test "$status" = 1
        grep -q 'UID changed' "$run/stderr"
        if [ "$scenario" = ns ]; then
            printf '%s\n' binding experiment quota role >"$run/expected"
            sort "$run/deletes" | diff "$run/expected" -
        else
            test ! -e "$run/deletes"
        fi
    fi
done
echo 'Kiri cleanup tests passed'
