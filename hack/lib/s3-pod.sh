# shellcheck shell=bash
# Sourced by hack/lake-warehouse.sh and hack/check-backup-store.sh: runs one
# short-lived pod that has an S3 key from the `datalake` store mounted as files,
# prints its log and removes everything again.
#
# The caller sets S3_POD_KEY (the remote Secret), S3_POD_TITLE (a short name) and
# defines `s3_pod_script` (prints the file /script/run.py) and `s3_pod_container`
# (prints the container's image, command, env and resources, indented by 6).
#
# The key is never on this machine, in an argument or in a log: an ExternalSecret
# made for this run brings it into a Secret, and both are deleted at the end, also
# after a failure, Ctrl-C, a closed terminal or a `kill`. The names are unique, so
# two runs do not disturb each other.
#
# The pod runs in datalake-storage with the lake-client label, because the network
# policies let such pods, and no others, reach Lakekeeper and Trino.

S3_POD_NS=datalake-storage
S3_POD_NAME="${S3_POD_TITLE:?}-$(printf '%04x%04x' "$RANDOM" "$RANDOM")"

s3_pod_manifests() {
  cat <<YAML
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: $S3_POD_NAME
  namespace: $S3_POD_NS
  labels: {app.kubernetes.io/name: $S3_POD_TITLE}
spec:
  refreshInterval: 1h
  secretStoreRef: {name: datalake, kind: ClusterSecretStore}
  target: {name: $S3_POD_NAME, creationPolicy: Owner, deletionPolicy: Delete}
  data:
    - {secretKey: access-key-id, remoteRef: {key: ${S3_POD_KEY:?}, property: access-key-id}}
    - {secretKey: secret-access-key, remoteRef: {key: $S3_POD_KEY, property: secret-access-key}}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: $S3_POD_NAME
  namespace: $S3_POD_NS
  labels: {app.kubernetes.io/name: $S3_POD_TITLE}
data:
  run.py: |
$(s3_pod_script | sed 's/^\(.\)/    \1/')
---
apiVersion: v1
kind: Pod
metadata:
  name: $S3_POD_NAME
  namespace: $S3_POD_NS
  labels:
    app.kubernetes.io/name: $S3_POD_TITLE
    datalake.agh.edu.pl/lake-client: "true"
spec:
  restartPolicy: Never
  activeDeadlineSeconds: 900
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: main
$(s3_pod_container)
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: {drop: [ALL]}
      volumeMounts:
        - {name: script, mountPath: /script, readOnly: true}
        - {name: keys, mountPath: /keys, readOnly: true}
        - {name: tmp, mountPath: /tmp}
  volumes:
    - name: script
      configMap: {name: $S3_POD_NAME}
    - name: keys
      secret: {secretName: $S3_POD_NAME, defaultMode: 0440}
    - name: tmp
      emptyDir: {sizeLimit: 200Mi}
YAML
}

s3_pod_cleanup() {
  trap '' INT TERM HUP
  # The ExternalSecret first and to the end: its controller would make the Secret
  # again. Then the Secret by name, without waiting for the garbage collector.
  if kubectl -n "$S3_POD_NS" delete externalsecret "$S3_POD_NAME" --ignore-not-found --wait=true >/dev/null 2>&1 &&
    kubectl -n "$S3_POD_NS" delete secret,pod,configmap "$S3_POD_NAME" --ignore-not-found --wait=true >/dev/null 2>&1; then
    return 0
  fi
  echo "WARNING: not everything was removed, and the Secret among it holds an S3 key. By hand:" >&2
  echo "  kubectl -n $S3_POD_NS delete externalsecret,secret,pod,configmap $S3_POD_NAME" >&2
}

# Why the pod does not run yet, in one line; empty when it does.
s3_pod_waiting_for() {
  kubectl -n "$S3_POD_NS" get pod "$S3_POD_NAME" -o jsonpath='{range .status.conditions[?(@.status=="False")]}{.reason}: {.message}; {end}{.status.containerStatuses[*].state.waiting.reason} {.status.containerStatuses[*].state.waiting.message}' 2>/dev/null |
    sed -e 's/ContainersNotReady: [^;]*; //g' -e 's/^ *$//'
}

s3_pod_run() {
  local phase="" waiting last="" i
  echo "kubectl context: $(kubectl config current-context)"
  trap s3_pod_cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'exit 129' HUP
  s3_pod_manifests | kubectl create -f - >/dev/null
  if ! kubectl -n "$S3_POD_NS" wait --for=condition=Ready "externalsecret/$S3_POD_NAME" --timeout=60s >/dev/null; then
    echo "FAIL: the store has no usable \`$S3_POD_KEY\` (hack/s3-key.sh put $S3_POD_KEY):" >&2
    kubectl -n "$S3_POD_NS" get externalsecret "$S3_POD_NAME" -o jsonpath='{.status.conditions[*].message}{"\n"}' >&2
    return 1
  fi
  for i in $(seq 1 190); do
    phase="$(kubectl -n "$S3_POD_NS" get pod "$S3_POD_NAME" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    case "$phase" in Succeeded | Failed) break ;; esac
    if [ "$phase" = Pending ]; then
      waiting="$(s3_pod_waiting_for)"
      [ "$waiting" = "$last" ] || { [ -z "$waiting" ] || echo "waiting: $waiting"; last="$waiting"; }
      # Pulling an image may take minutes. These do not get better by waiting.
      case "$waiting" in *ImagePullBackOff* | *InvalidImageName* | *CreateContainerConfigError*) break ;; esac
      [ "$i" -lt 60 ] || break
    fi
    sleep 5
  done
  kubectl -n "$S3_POD_NS" logs "$S3_POD_NAME" 2>/dev/null || true
  [ "$phase" = Succeeded ] && return 0
  echo "FAIL: $S3_POD_TITLE (pod phase: ${phase:-unknown})" >&2
  if [ "$phase" != Failed ]; then
    kubectl -n "$S3_POD_NS" get events --field-selector "involvedObject.name=$S3_POD_NAME" --sort-by=.lastTimestamp >&2 || true
  fi
  return 1
}
