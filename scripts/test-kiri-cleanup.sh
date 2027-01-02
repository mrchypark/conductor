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
run_id=mock-run
sleep() { :; }
kubectl() {
    case " $* " in
        *' --request-timeout=30s get timeout ') return 124 ;;
        *' --request-timeout=15s '*) ;;
        *) echo "missing timeout: $*" >>"$root/errors"; return 1 ;;
    esac
    shift 3 # --context kiri --request-timeout=15s
    if [ "$1" = -n ]; then shift 2; fi
    case "$1:$2" in
        create:namespace) echo '{"kind":"Namespace","metadata":{"name":"mock"}}'; return ;;
        create:quota) echo '{"kind":"ResourceQuota","metadata":{"name":"conductor-dr"}}'; return ;;
        create:-f)
            if [ "$3" != "$tmp/pending.json" ] || ! jq -e '
                .metadata.labels["conductor-proof-run"]=="mock-run"
            ' "$3" >/dev/null; then echo "invalid intent" >>"$root/errors"; return 1; fi
            cp "$3" "$root/server.json"
            return 124 ;;
        get:-f)
            if [ "$3" != "$tmp/pending.json" ] || ! cmp -s "$3" "$root/server.json"; then
                echo "missing pending intent" >>"$root/errors"; return 1
            fi
            if ! grep -q 'Create unconfirmed' "$root/stderr"; then
                echo get >>"$root/retries"
                return 124
            fi
            echo get >>"$root/reads"
            case "$scenario" in
                *-unknown) return 124 ;;
                *-foreign) label=other ;;
                *) label=mock-run ;;
            esac
            jq --arg uid "${scenario%%-*}-uid" --arg label "$label" '
                .metadata.uid=$uid | .metadata.labels["conductor-proof-run"]=$label
            ' "$root/server.json"
            return ;;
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
    if [ "$4" != -f ] || ! jq -e --arg uid "$key-uid" '
        .apiVersion=="v1" and .kind=="DeleteOptions" and .preconditions.uid==$uid
    ' "$5" >/dev/null; then echo "bad DeleteOptions" >>"$root/errors"; exit 1; fi
    touch "$root/$key"
}
ns_uid='ns-uid'
role_uid=role-uid
binding_uid=binding-uid
quota_uid=quota-uid
experiment_uid=experiment-uid
SH
sed -n '/^kc() {/p; /^bounded() {/p
    /^create_uid() {/,/^service_target() {/ { /^service_target() {/!p; }
    /^cleanup() {/,/^trap cleanup EXIT$/p' kiri-ha.sh >>"$root/run"
grep -qx 'trap cleanup EXIT' "$root/run"
cat >>"$root/run" <<'SH'
case "$scenario" in
    ns-*|quota-*)
        role_uid=; binding_uid=; quota_uid=; experiment_uid=
        case "$scenario" in
            ns-*) ns_uid=; ns_uid=$(create_uid namespace "$ns") ;;
            quota-*) quota_uid=$(create_uid quota conductor-dr -n "$ns" --hard=pods=0) ;;
        esac
        echo "unexpected create success" >>"$root/errors" ;;
    *) kc get timeout ;;
esac
SH

for scenario in timeout replaced ns quota-owned quota-foreign quota-unknown ns-owned ns-foreign ns-unknown; do
    run=$root/$scenario
    mkdir "$run"
    status=0
    sh "$root/run" "$run" "$scenario" 2>"$run/stderr" || status=$?
    if [ -s "$run/errors" ]; then cat "$run/errors" >&2; exit 1; fi
    test ! -d "$run/work"
    if [ "${scenario#*-}" != "$scenario" ]; then
        test "$status" = 1
        test "$(wc -l <"$run/retries")" -eq 3
        case "$scenario" in
            *-owned)
                test "$(wc -l <"$run/reads")" -eq 1
                if [ "$scenario" = quota-owned ]; then
                    printf '%s\n' quota ns >"$run/expected"
                else
                    echo ns >"$run/expected"
                fi
                diff "$run/expected" "$run/deletes"
                diff "$run/expected" "$run/confirmed" ;;
            *)
                test "$(wc -l <"$run/reads")" -eq 3
                grep -q 'Unresolved creation' "$run/stderr"
                test ! -e "$run/deletes" ;;
        esac
    elif [ "$scenario" = timeout ]; then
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
