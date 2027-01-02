#!/bin/sh
# Run only against an isolated Kiri namespace provisioned by the two owners.
# Secrets are mounted by kubelet; their contents never pass through this shell.
set -eu
umask 077
# The owners arrange authority faults. Disconnected modes require actual
# connection failures, not HTTP error responses.
usage() {
    echo 'usage: kiri-service-execution.sh ISOLATED_NAMESPACE [normal|delivery_denied|delivery_unauthorized|grant_denied|provider_denied|grant_unavailable|connector_unavailable|role_revoke|consumer_disabled|grant_disconnected|issuer_disconnected]' >&2
    exit 2
}
[ "$#" -ge 1 ] && [ "$#" -le 2 ] || usage
ns=$1
mode=${2-normal}
auth_secret=conductor-auth
grant_secret=conductor-grant
# Switch both mounts together: the logout fixture has its own issuer,
# signing keys, service identities, Grant dataset and PEP key.
case "${CONDUCTOR_TEST_PROFILE-default}" in
    default) ;;
    logout)
        [ "$mode" != role_revoke ] || usage
        auth_secret=conductor-auth-logout-probe
        grant_secret=conductor-grant-probe
        ;;
    *) usage ;;
esac
mount=''
volume=''
case "$mode" in
    normal|delivery_denied|delivery_unauthorized|grant_denied|provider_denied|grant_unavailable|connector_unavailable|consumer_disabled|grant_disconnected|issuer_disconnected) ;;
    role_revoke)
        mount='        - {name: revoke, mountPath: /fixture/revoke, readOnly: true}'
        volume='    - name: revoke
      secret: {secretName: conductor-revoke, defaultMode: 0440}'
        ;;
    *) usage ;;
esac
label=$(printf '%s' "$mode" | tr '_' '-')
case "$ns" in ""|default|kube-*|*[!a-z0-9-]*) echo 'invalid test namespace' >&2; exit 2;; esac
cd "$(dirname "$0")/.."
kiri_service() { kubectl --context kiri --namespace "$ns" "$@"; }
tmp=$(mktemp -d)
pod=
cleanup_service() {
    result=$?
    trap - EXIT HUP INT TERM
    if [ -n "$pod" ]; then
        kiri_service delete pod "$pod" --ignore-not-found --wait --timeout=90s || result=1
    fi
    if [ -f "$tmp/conductor.test" ]; then unlink "$tmp/conductor.test"; fi
    rmdir "$tmp" || result=1
    exit "$result"
}
trap cleanup_service EXIT
trap 'exit 1' HUP INT TERM
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go test -mod=readonly -c -ldflags '-s -w' -o "$tmp/conductor.test" ./cmd/conductor
pod=$(kiri_service create -o jsonpath='{.metadata.name}' -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  generateName: conductor-service-test-
  labels: {conductor-test: $label}
spec:
  terminationGracePeriodSeconds: 1
  restartPolicy: Never
  automountServiceAccountToken: false
  activeDeadlineSeconds: 420
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    runAsGroup: 65532
    fsGroup: 65532
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: test
      image: busybox:1.37
      command: ["sleep","420"]
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: input, mountPath: /fixture}
        - {name: auth, mountPath: /fixture/auth, readOnly: true}
        - {name: grant, mountPath: /fixture/grant, readOnly: true}
$mount
  volumes:
    - name: input
      emptyDir: {medium: Memory}
    - name: auth
      secret: {secretName: $auth_secret, defaultMode: 0440}
    - name: grant
      secret: {secretName: $grant_secret, defaultMode: 0440}
$volume
YAML
)
kiri_service wait --for=condition=Ready "pod/$pod" --timeout=90s
kiri_service exec -i "$pod" -- sh -c 'cat >/tmp/conductor.test && chmod 700 /tmp/conductor.test' <"$tmp/conductor.test"
kiri_service exec "$pod" -- env CONDUCTOR_LIVE_DIR=/fixture CONDUCTOR_LIVE_MODE="$mode" /tmp/conductor.test -test.run '^TestScheduledLive$' -test.v -test.timeout 3m
