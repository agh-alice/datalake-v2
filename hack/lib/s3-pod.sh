# shellcheck shell=bash
# Sourced by hack/lake-warehouse.sh and hack/db-backups.sh: runs one short-lived Job
# that has an S3 key from the `datalake` store mounted as files, prints its log and
# removes everything again.
#
# The caller sets S3_POD_KEY (the remote Secret), S3_POD_TITLE (a short name) and
# defines `s3_pod_files` (prints the files that go to /script) and `s3_pod_container`
# (prints the container's image, command, env and resources, indented by 10).
#
# The key is never on this machine, in an argument or in a log: an ExternalSecret
# made for this run brings it into a Secret. Both are deleted at the end, also after a
# failure, Ctrl-C, a closed terminal or a `kill`. If this script dies without a chance
# to do that (kill -9, a lost connection), Kubernetes does it: the Job owns the
# ExternalSecret, which owns the Secret, and the Job removes itself two minutes after
# it has ended, which it does after 15 minutes at the latest, or after the caller's
# S3_POD_DEADLINE seconds.
#
# The names are unique, so two runs do not disturb each other. The pod runs in
# datalake-storage with the lake-client label, because the network policies let such
# pods, and no others, reach Lakekeeper and Trino.

S3_POD_NS=datalake-storage
S3_POD_NAME="${S3_POD_TITLE:?}-$(printf '%04x%04x' "$RANDOM" "$RANDOM")"

s3_pod_job() {
  cat <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: $S3_POD_NAME
  namespace: $S3_POD_NS
  labels: {app.kubernetes.io/name: $S3_POD_TITLE}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: ${S3_POD_DEADLINE:-900}
  ttlSecondsAfterFinished: 120
  template:
    metadata:
      labels:
        app.kubernetes.io/name: $S3_POD_TITLE
        datalake.agh.edu.pl/lake-client: "true"
    spec:
      restartPolicy: Never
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

# What the pod mounts. It waits for these, so they can come after the Job, which has
# to be there first to own them.
s3_pod_mounts() { # s3_pod_mounts <uid of the Job>
  local owner="ownerReferences: [{apiVersion: batch/v1, kind: Job, name: $S3_POD_NAME, uid: \"$1\"}]"
  cat <<YAML
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: $S3_POD_NAME
  namespace: $S3_POD_NS
  labels: {app.kubernetes.io/name: $S3_POD_TITLE}
  $owner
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
  $owner
data:
$(for file in $(s3_pod_files); do echo "  $(basename "$file"): |"; sed 's/^\(.\)/    \1/' "$file"; done)
YAML
}

s3_pod_manifests() {
  s3_pod_job
  echo ---
  s3_pod_mounts "known when it runs"
}

s3_pod_cleanup() {
  trap '' INT TERM HUP
  # The ExternalSecret first and to the end: its controller would make the Secret
  # again. Then the Secret by name, without waiting for the garbage collector.
  if kubectl -n "$S3_POD_NS" delete externalsecret "$S3_POD_NAME" --ignore-not-found --wait=true >/dev/null 2>&1 &&
    kubectl -n "$S3_POD_NS" delete secret,job,configmap "$S3_POD_NAME" --ignore-not-found --wait=true >/dev/null 2>&1; then
    return 0
  fi
  echo "WARNING: not everything of $S3_POD_NS/$S3_POD_NAME could be removed, and its Secret holds an S3 key." >&2
  echo "Kubernetes removes it with the Job within $((${S3_POD_DEADLINE:-900} / 60 + 2)) minutes. To do it now:" >&2
  echo "  kubectl -n $S3_POD_NS delete externalsecret,secret,job,configmap $S3_POD_NAME" >&2
}

s3_pod_get() { # s3_pod_get <jsonpath below the pod>
  kubectl -n "$S3_POD_NS" get pod -l "batch.kubernetes.io/job-name=$S3_POD_NAME" -o jsonpath="{range .items[*]}$1{end}" 2>/dev/null || true
}

# Why the pod does not run yet, in one line; empty when it does.
s3_pod_waiting_for() {
  s3_pod_get '{range .status.conditions[?(@.status=="False")]}{.reason}: {.message}; {end}{.status.containerStatuses[*].state.waiting.reason} {.status.containerStatuses[*].state.waiting.message}' |
    sed -e 's/ContainersNotReady: [^;]*; //g' -e 's/^ *$//'
}

s3_pod_run() {
  local phase="" waiting last="" uid i
  trap s3_pod_cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'exit 129' HUP
  uid="$(s3_pod_job | kubectl create -f - -o jsonpath='{.metadata.uid}')"
  [ -n "$uid" ] || { echo "FAIL: the Job was not created" >&2; return 1; }
  s3_pod_mounts "$uid" | kubectl create -f - >/dev/null
  if ! kubectl -n "$S3_POD_NS" wait --for=condition=Ready "externalsecret/$S3_POD_NAME" --timeout=60s >/dev/null; then
    echo "FAIL: the store has no usable \`$S3_POD_KEY\` (hack/s3-key.sh put $S3_POD_KEY):" >&2
    kubectl -n "$S3_POD_NS" get externalsecret "$S3_POD_NAME" -o jsonpath='{.status.conditions[*].message}{"\n"}' >&2
    return 1
  fi
  for i in $(seq 1 $((${S3_POD_DEADLINE:-900} / 5 + 10))); do
    phase="$(s3_pod_get '{.status.phase}')"
    case "$phase" in Succeeded | Failed) break ;; esac
    if [ "$phase" != Running ]; then
      waiting="$(s3_pod_waiting_for)"
      [ "$waiting" = "$last" ] || { [ -z "$waiting" ] || echo "waiting: $waiting"; last="$waiting"; }
      # Pulling an image may take minutes. These do not get better by waiting.
      case "$waiting" in *ImagePullBackOff* | *InvalidImageName* | *CreateContainerConfigError*) break ;; esac
      [ "$i" -lt 60 ] || break
    fi
    sleep 5
  done
  kubectl -n "$S3_POD_NS" logs "job/$S3_POD_NAME" 2>/dev/null || true
  [ "$phase" = Succeeded ] && return 0
  echo "FAIL: $S3_POD_TITLE (pod phase: ${phase:-none})" >&2
  if [ "$phase" != Failed ]; then
    kubectl -n "$S3_POD_NS" get events --sort-by=.lastTimestamp 2>/dev/null | grep -F "$S3_POD_NAME" >&2 || true
  fi
  return 1
}
