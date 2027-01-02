# Runbook: tenant deployment on `alice-k8s-datalake`

Historical name (`bootstrap-cyfronet.md`) kept so existing links don't
break. The content is not a bootstrap anymore — the platform team owns and
already runs the cluster. This is now the tenant runbook: what they own,
what we own, how a commit becomes a live change, how to roll one back, and
what to do when a sync goes wrong. Read `README.md`'s Layout/Ownership
tables first if this is unfamiliar territory.

**Switching the lake on when the S3 bucket arrives is section 8.**

Statements about the cluster carry the date they were checked. Re-check before
relying on an old one.

## 1. The seam: what the platform owns, what we own

The platform runs Argo CD on a separate **hub** cluster and manages
`alice-k8s-datalake` remotely (repo `github.com/agh-alice/alice-k8s-gitops`,
private). We never get hub access — no ArgoCD UI, no CLI, no credentials.
What we get is:

- **kubectl to the tenant cluster itself** (`alice-k8s-datalake`), scoped to
  observing our own three namespaces and whatever the platform's RBAC
  allows — enough to read pods, events, `Cluster`/`ExternalSecret` status,
  logs. Not enough to force a sync, pause auto-sync, or see anything
  ArgoCD-side.
- **git**, the only real control surface: what's live is *only* ever a
  function of what's committed (§2).

**Platform-owned** (their cluster, their operators, applied for real —
verified live 2026-08-06 unless noted): node pools and placement labels;
CloudNativePG 1.30, External Secrets 2.8, Argo Workflows v4.0.8 (scoped to
`datalake-orchestration` via `controller.workflowNamespaces` — the chart's
own default is `["default"]`, which would have silently never run our
CronWorkflows had the platform not overridden it); kube-prometheus-stack;
Dex; cert-manager; Traefik; Cinder CSI and its StorageClasses; the three
tenant namespaces (`datalake-storage`, `datalake-compute`,
`datalake-orchestration`, labels `tenant: datalake` +
`datalake.agh.edu.pl/{tier,placement}`); two `ClusterSecretStore`s (ESO
Kubernetes provider) — `platform` (`remoteNamespace: eso-secret-source`,
read-only to us) and, since 2026-08-07, `datalake`
(`remoteNamespace: eso-secret-source-datalake`, the one namespace under
this scheme we can write, verified live 2026-08-07) — our `ExternalSecret`
objects target `datalake`; their Alertmanager (adopts our `PrometheusRule`s
via `release: monitoring`,
`ruleNamespaceSelector: {}` — label-only, any namespace); the AppProject and
the `platform/datalake/applicationset.yaml` that generates our three
Applications.

**We own**: the three tier Helm charts (`envs/prod/{storage,compute,
orchestration}`); Lakekeeper and Trino as chart *dependencies* inside the
storage/compute charts (not standalone Applications — see below for why);
the `landing` and `catalog` CNPG `Cluster` CRs (landing DB and Lakekeeper's
catalog DB; see §3a for why they are not called `mon-data`/`lakekeeper-db`);
the ingest CronWorkflows (`ingest.enabled`, §8.7) and their namespaced RBAC; hand-authored `PrometheusRule`/`PodMonitor`
objects; `ExternalSecret` objects (the *pointer*, not the credential
material behind it — see §5's per-item split of who provisions what);
Iceberg contract views (applied at runtime by `alice-ingest apply-views`,
not a Kubernetes object at all).

**The seam's enforceable test**: `clusterResourceWhitelist: []` on the
platform's AppProject. Every object every tier chart renders must be
namespaced — no CRDs, ClusterRoles, ClusterRoleBindings, StorageClasses,
Namespaces, PriorityClasses, ValidatingAdmissionPolicies, or any other
cluster-scoped kind. This is why Lakekeeper and Trino had to become chart
*dependencies* (`envs/prod/{storage,compute}/Chart.yaml`'s `dependencies:`,
vendored via `Chart.lock`) instead of their own ArgoCD Applications the way
`apps/infra/*.yaml` used to wrap them — the three-Application, zero-extra-
cluster-resource shape doesn't allow a fourth. Three independent things
enforce the same rule, on purpose: `hack/check-seam.sh` locally, the same
script as a required PR check in CI (`.github/workflows/lint.yaml` →
`make lint`), and the AppProject itself at sync time on the real cluster.
The first two catch a violation before merge; the third is what actually
protects the shared cluster if the first two are ever wrong.

## 2. How a change reaches the cluster

```
merge to main (dry source)
  -> platform's Argo CD hub, Source Hydrator
     runs `helm template` per tier with values.yaml only
  -> commits the rendered manifests to environments/prod
  -> datalake-{storage,compute,orchestration} Applications
     (automated, selfHeal, prune) sync from environments/prod
```

**Merging to `main` deploys.** There is no second pull request and nobody reviews
the rendered manifests in between (an earlier version of this page described an
`environments/prod-next` branch; it does not exist, checked 2026-12-22). A
change that must not change production has to be shown to render the same before
it is merged: run the command in `envs/prod/<tier>/hydrator.metadata` on
`environments/prod` for both commits and compare. Afterwards the diff of
`environments/prod` shows what really changed.

The `values.yaml only` line above holds since 2026-12-22: the platform's
ApplicationSet sets `sourceHydrator.drySource.helm.valueFiles: [values.yaml]`
(alice-k8s-gitops PR #13). Before that the hydrator rendered bare, with no
`-f`, a materially different shape: a `key: null` in our values then does not
delete a subchart default, and production Trino served the `tpch`/`tpcds`
demo catalogs.

**A change to the hydrator's settings does nothing until the next commit on
`main`.** Argo CD 3.5 skips a dry commit it has already hydrated without
looking at the settings (`commitserver/commit/commit.go`, `IsHydrated`): the
Application reports `Hydrated`/`Synced` with the old manifests. Seen with
PR #13. `envs/prod/<tier>/hydrator.metadata` on `environments/prod` shows the
command the current manifests were really rendered with.

Three tier charts, three Applications, one dry source path each:
`envs/prod/storage`, `envs/prod/compute`, `envs/prod/orchestration` on
branch `main` — exactly what the platform's ApplicationSet expects
(confirmed against our own kind mirror, `environments/kind/apps/*.yaml`,
which uses the identical `drySource.path`/`targetRevision: main` shape,
differing only in `syncSource.targetBranch` and the extra
`values-kind.yaml`). **This repo's layout does not need to change** for
their ApplicationSet to work as designed.

**Two things on the platform's side that this depends on** (both hold today; they
matter if the ApplicationSet is ever rewritten):

1. **`drySource.helm.namespace` must be set explicitly per tier**, not left
   to default from `destination.namespace`. Live-verified on kind (Task 4,
   same ArgoCD version, same Source Hydrator rc2/beta channel): the
   Application CRD's schema documents `sourceHydrator.drySource.helm.
   namespace` as defaulting to the destination namespace when empty, but
   that fallback does not actually work at this ArgoCD version — the
   hydrator's own rendered `manifest.yaml` had `namespace: argocd` (the
   Application's *own* namespace) baked into Lakekeeper's `db-migration`
   Job, and the sync hung forever waiting on a hook pod that could never
   start (it referenced Secrets living in `datalake-storage`, not
   `argocd`). Every hand-authored template in our charts hardcodes its own
   namespace and is unaffected, but Lakekeeper's and Trino's *upstream*
   templates rely on normal Helm release-namespace semantics for anything
   that doesn't self-declare one — see `environments/kind/apps/
   datalake-storage.yaml`'s header comment for the full reproduction. Our
   kind mirror sets `drySource.helm.namespace` explicitly per tier as the
   fix; the real ApplicationSet needs the same.
2. **Chart repo egress + AppProject `sourceRepos`.** `envs/prod/storage`
   and `envs/prod/compute` declare remote Helm dependencies
   (`https://lakekeeper.github.io/lakekeeper-charts/`,
   `https://trinodb.github.io/charts`) that `helm dependency build` must
   fetch at render time — `charts/*.tgz` is gitignored, not vendored in
   Git. The hub's repo-server needs network egress to both, and if their
   tenant AppProject enforces a `sourceRepos` allowlist the way our own
   kind-only Project does (`environments/kind/project.yaml`), both URLs
   need to be on it. A dependency without a repository (`envs/prod/compute/charts/lake-catalog`)
   is in this repository and needs neither.

## 3. How to roll back

Git is the only control surface (§1) — there is no `kubectl apply` shortcut
and no hub access to force or pause a sync.

1. **Revert the commit on `main`** (`git revert`, pull request, merge). The
   hydrator renders the reverted state into `environments/prod` and Argo CD syncs
   it. Do not revert on `environments/prod`: the next hydration overwrites it.
2. **Prune is armed for everything except the two databases.**
   `syncPolicy.automated: {prune: true, selfHeal: true}` with
   `ServerSideApply=true`: anything that disappears from the rendered
   manifest is deleted from the live cluster automatically, no confirmation
   step. That is true for every object the three tiers render: Lakekeeper's
   Deployment, ExternalSecrets, CronWorkflows, PrometheusRules, RBAC — with
   one deliberate exception. The storage tier's two CNPG `Cluster` objects
   (`catalog` and `landing`, `envs/prod/storage/templates/lakekeeper-db.yaml`
   and `landing-db.yaml`) carry
   `argocd.argoproj.io/sync-options: Prune=false,Delete=false`. A revert
   that drops one of those `Cluster` blocks from the rendered manifest does
   **not** delete it: per ArgoCD's own sync-options docs (pinned
   `v3.5.0-rc2`), the app instead goes `OutOfSync` (extra resource present)
   and leaves the live object alone. Without that annotation, a revert
   would delete the `Cluster`, the operator would tear the instance down,
   and the PVC would go with it via ownerReference, recoverable only as an
   orphaned Cinder volume (`cinder-perf`'s `reclaimPolicy: Retain`,
   confirmed live 2026-08-07) through a manual PV-rebinding exercise
   mid-incident. That is the wrong failure mode for the one procedure meant
   to make things safer, so it's fenced off. `Delete=false` is the second
   half of that fence, for a path `Prune=false` doesn't cover: cascading
   deletion when the *Application itself* is deleted (ArgoCD's
   `resources-finalizer.argocd.argoproj.io` finalizer), not just when a
   resource drops out of a synced manifest. We can't confirm whether the
   hub's ApplicationSet sets that finalizer on our three Applications —
   same "unverified from our side" gap as everything else in §5 — so both
   options are set rather than assuming it doesn't apply.

   **What a revert does and does not remove:** a revert of the storage tier
   removes the workload shape around a database (its Deployment, its
   ExternalSecrets, its PodMonitors) and leaves the `Cluster`, and its
   data, running on whatever version was last synced. Nothing else in the
   three tiers carries this fence, deliberately: blanket-protecting every
   resource would turn normal GitOps pruning (removing what should
   actually be gone — a retired CronWorkflow, a renamed Secret) into
   permanent litter that never cleans up. Only the two objects whose
   deletion is irreversible outside a manual recovery exercise get the
   exception. Diff what the rollback PR actually removes regardless; if it
   touches anything else, prune will still take it, immediately, no
   confirmation.
3. **To actually decommission a database, do it on purpose.** Removing a
   `Cluster` for real now takes a deliberate second step: drop (or edit)
   its `sync-options: Prune=false,Delete=false` annotation and the
   `Cluster` block, in a commit of its own (not folded into an unrelated
   revert), with the PR description saying plainly that it deletes the
   `Cluster` and its PVC live. Review it as a data-loss change, on the same
   footing as any other change that reaches prod (§2).
4. **Don't hand-fix live objects with kubectl.** selfHeal reconciles on a
   short loop (minutes) and reverts any manual edit back to whatever the
   synced branch says — a kubectl edit doesn't fix anything, it just adds a
   race you'll lose.

The kind harness mirrors this: `environments/kind/apps/datalake-storage.yaml`
renders the identical `envs/prod/storage` templates (only `values-kind.yaml`
differs), so the same `Prune=false` fence is live on kind's
`catalog`/`landing` Clusters too — a revert on kind behaves the same
way it would in prod, which is the point of the mirror.

### 3a. The databases' names

One value each (`landingDb.name`, `lakekeeperDb.name` in `envs/prod/storage/values.yaml`):
`landing` and `catalog`. Services (`landing-rw`, `landing-ro`), PodMonitors, the alerts'
`job` and `cluster` labels and the backups follow them. The PostgreSQL *database* inside
`landing` is still called `mon_data`. The predecessors `mon-data` and `lakekeeper-db` were
deleted on 2026-12-22 with the owner's consent; three of their volumes are left as
`Released`. No database object is expected to be OutOfSync any more: one that is, is a
finding.

The read-only role is declarative: `landing` creates `landing_ro` from the remote key
`landing-ro`, which Trino's own ExternalSecret reads too. There is no SQL for it.

## 4. When a sync goes wrong

No hub access means no ArgoCD UI/CLI to read sync state directly — infer it
from the tenant cluster's own object state and from GitHub.

- **General triage:**
  `kubectl get externalsecret,cluster.postgresql.cnpg.io,deployment,
  cronworkflow -n datalake-<tier>`, then `kubectl describe` on anything not
  Ready/Synced, then `kubectl get events -n datalake-<tier>
  --sort-by=.lastTimestamp`.
- **`ExternalSecret` never produces its target `Secret`:** check the remote
  Secret actually exists in `eso-secret-source-datalake`
  (`kubectl -n eso-secret-source-datalake get secret <name>`) and that its keys match
  our `remoteRef.property` values exactly. ESO fails loud here — no
  `optional: true` anywhere in this repo's `ExternalSecret`s — so a missing
  remote key means the target `Secret` never appears at all (pods relying on
  it sit in `CreateContainerConfigError`), not a silently-empty one.
- **CronWorkflow pod stuck `Pending`:** almost always placement. Storage's
  `pool: db` `nodeSelector` needs that label present on a schedulable node;
  compute's coordinator carries an explicit `nodeAffinity` exclusion on
  `datalake.agh.edu.pl/role=database` (§5, the missing-taint workaround) —
  if that label ever moves to different nodes without updating the chart,
  the coordinator has nowhere to schedule.
- **Trino serves `landing` (+ Trino's built-in `system`) but no `lake`
  catalog:** expected until the lake is switched on (§8).
- **Trino's new pod does not start after a change to its Secret or catalogs:**
  the old pod keeps serving meanwhile. `CreateContainerConfigError`: the Secret
  in its `envFrom` does not exist, look at the ExternalSecret of that name. A
  crash with `Environment variable is not set`: a catalog file names a key that
  the Secret lacks; one such line stops every catalog.
- **A tier keeps syncing an OLD render after the ApplicationSet is created
  or restored** (seen 2026-12-22, un-parking): the storage Application was
  created while `environments/prod` still held the August render and
  auto-synced it nine seconds before the hydrator pushed the new one. The
  old render pointed Lakekeeper at a database that no longer existed, so its
  migration hook (an Argo `Sync` hook with **no deadline**, retrying
  `wait-for-db` up to 100 times per pass and restarting) held the operation
  open. Compute and orchestration took the new render; storage did not.
  **Why failing the hook once is not enough:** Argo CD 3.5 gives every
  automated sync operation a built-in `Retry: {Limit: 5}` (controller
  `autoSync`, used unless `spec.syncPolicy.retry` is set), and a retry
  replays the operation's ORIGINAL revision. Each failed hook therefore
  brought the same stale operation back. Signs: `lakekeeper-config-envs`
  still names the old database host, a new hook Job appears minutes after
  the previous one failed, and objects that the new render no longer
  contains (old-named PodMonitors) are never pruned.
  Recovery, in our control and deleting nothing: fail each stale retry's
  hook — `kubectl -n datalake-storage patch job lakekeeper-db-migration-1
  --type=merge -p '{"spec":{"activeDeadlineSeconds":30}}'` — only while
  `lakekeeper-config-envs` still names the OLD host, until the retries run
  out; auto-sync then targets the new revision (it differs from the failed
  one) and Argo replaces the hook itself (`before-hook-creation`). On
  2026-12-22 two failed retries were enough. A new commit on `main` does
  **not** help when the rendered manifests are unchanged: the hydrator then
  records the dry SHA as a git note (`refs/notes/hydrator.metadata`) on the
  existing hydrated commit and the target revision does not move.
  Prevention: (1) hydrate before the Applications exist — let the hydrator
  write the new render to `environments/prod` first, then create or restore
  the ApplicationSet; (2) the platform's ApplicationSet should set
  `syncPolicy.retry` with `refresh: true`, so retries pick up the latest
  revision instead of replaying a stale one.
- **Escalation:** `alice-k8s-gitops` issue #3 is the live coordination
  thread this whole plan was negotiated over (node facts, quotas, storage
  class trade-offs, the taint regression) — continue there, or open a new
  issue referencing it. There is no direct channel to the hub cluster.

## 5. Open dependencies (checked 2026-08-06 unless noted)

- **S3.** The bucket, its keys and some answers from Cyfronet: §8.

- **Alerts reach nobody yet.** Our rules are evaluated, and Alertmanager has them, but
  its only receiver is `null` (platform repository, `addons/monitoring/values.yaml`). A
  webhook URL from the owner is not enough: the receiver, a route for
  `namespace=~"datalake-.*"` and the Secret with the URL have to be added there, and one
  test alert has to be confirmed by a person. `echoReceiver`
  (`envs/prod/orchestration/values-kind.yaml`) proves the same chain on kind.

- **ResourceQuotas (their issue #8).** Not yet applied — confirmed live
  2026-08-06, `kubectl get resourcequota -A` shows none in any `datalake-*`
  namespace. Our per-tier requests are sized and were reported against the
  agreed figures and fit comfortably (all figures requests.cpu /
  requests.memory / limits.memory): storage 2.2 CPU/13.25Gi/26.5Gi (after the
  2026-12-22 landing-DB sizing to the July brief, 4Gi/8Gi per instance; was
  7.25Gi/14.5Gi) against a 12 CPU/48Gi ask, compute 2 CPU/8Gi/10Gi against 12 CPU/28Gi, orchestration
  1.75 CPU/3.5Gi/7Gi (worst-case concurrent DAG overlap) against 8 CPU/16Gi
  (full arithmetic: `.superpowers/sdd/progress.md`, Plan 5 Task 3 entries).
  Nothing in this repo enforces those totals until the platform applies the
  actual quota objects — a values change that pushes real usage above the
  agreed figures today would only be caught by manual review.

- **Storage class trade-off, unresolved.** No live StorageClass is both the
  fast default and expandable — confirmed live 2026-08-06: `cinder-perf`
  (default, fastest, `n.performance`) has `allowVolumeExpansion: false`;
  `csi-cinder-sc-retain` is expandable but is the untyped/slow cloud-default
  tier, and volumes keep their provisioned type forever (no migrating a live
  PVC to a different class later). We chose to size the full working set up
  front on `cinder-perf` rather than trade away IOPS for future
  expandability: landing DB 3×100Gi (300Gi, the July brief's figure; was
  40Gi per instance), catalog DB 2×10Gi (20Gi; 2×5Gi until 2026-12-23) — the datalake-storage
  storage quota must cover 320Gi, which this repo cannot verify — see
  `envs/prod/storage/values.yaml`'s comments for the reasoning. Revisit the
  sizing if the platform ever flips `allowVolumeExpansion` on `cinder-perf`.

## 6. Retired — don't go looking for these

- **`make sops-setup` / `.sops.yaml` / the SOPS-encrypted deploy-key flow.**
  This existed because we used to run our *own* ArgoCD on the target
  cluster and had to get a repo-write credential into it ourselves. The
  platform's hub-side ArgoCD makes that the platform's problem now — a real
  deploy key still gets generated (§5), it's just handed over out-of-band
  instead of encrypted into this repo. `make sops-setup` still runs if
  invoked but nothing in the current flow calls for it.
- **`apps/project.yaml` / `apps/infra/*.yaml`.** Retired in Task 4 — the
  platform owns the real AppProject and every operator that used to live
  under `apps/infra/` (CNPG, ESO, kube-prometheus-stack, Dex, Argo
  Workflows). Lakekeeper and Trino moved to chart dependencies (§1), not to
  a platform-owned operator.
- **Dex GitHub-org OIDC configuration.** Dex is platform-owned in prod —
  not deployed from this repo at all (`environments/kind/infra/dex.yaml` is
  kind-only, standing up a mock connector purely so kind's own OIDC-relying
  parties, i.e. Grafana, have something to test against). **Lakekeeper
  currently runs open-auth in every environment including prod**
  (`envs/prod/storage/values.yaml`'s `authz.backend`/`auth.oauth2` comment —
  both unset, ported unchanged from the retired standalone Application).
  This is a known, explicitly-flagged gap, not an oversight — Task 2 ported
  existing values and did not redesign the security posture; it's out of
  Plan 5's scope. If Lakekeeper ever needs to authenticate against the
  platform's real Dex, that's new work, not a resumption of this section.

## 7. Verify

There is no tenant equivalent of `make kind-verify` yet. Options, same as
before: extend `hack/kind-verify.sh` into a script parameterized by
kubeconfig/namespace-prefix so it can point at either environment, or run
its component probes by hand against the tenant cluster's context. At
minimum, after a sync:

```bash
kubectl get externalsecret,cluster.postgresql.cnpg.io -n datalake-storage
kubectl get deployment -n datalake-compute
kubectl get cronworkflow -n datalake-orchestration
```

## 8. S3 day: switching the lake on

What "on" means here: Lakekeeper has a warehouse on Cyfronet's S3, Trino has a
`lake` catalog, and both databases are backed up. The ingest is not part of that
day: what has to be true before it goes on is in 8.7.

Everything is built for an S3 without STS: Lakekeeper, Trino, the ingest and the
backups each use a static key, and Lakekeeper hands out neither credentials nor
request signatures. Settings are in Git (`global.lake` in
`envs/prod/compute/values.yaml`, `backups` in `envs/prod/storage/values.yaml`); keys
are only ever in Secrets in `eso-secret-source-datalake`, each with the properties
`access-key-id` and `secret-access-key`:

| Secret there | Used by |
|---|---|
| `lake-s3` | Lakekeeper (keeps its own encrypted copy), Trino, later the ingest |
| `lake-s3-ro` (only if Cyfronet offers read-only keys) | Trino, with `global.lake.readOnlyKey: true` |
| `db-backup-s3` | the database backups |

**Every client has to be tried itself.** Four different S3 libraries and several
database drivers are involved, and one of them working says nothing about the
others: on 2026-12-22 a login setting that PostgreSQL's own tools accepted locked the
collector's older JDBC driver out for 12 minutes. What each check really uses:

| Check | Client | The same as in |
|---|---|---|
| `lake-warehouse.sh ensure`, `rotate-keys` | Lakekeeper's own (Rust) | Lakekeeper |
| `lake-warehouse.sh verify` | pyiceberg with botocore, in the ingest image | the ingest |
| `lake-warehouse.sh verify --trino` | Trino's (AWS SDK for Java) | Trino |
| `db-backups.sh try`, `chain` | Barman with boto3, in the plugin's image | the backups |
| `db-backups.sh verify` | the running databases and their sidecars, then the bucket | the backups |
| `make status` in cern-jobs-collector (`mlclient.md`), no `JobsCollector...` or `Landing...` alert | the programs' JDBC driver | the new collector, the fetcher |
| nothing here | DuckDB | the ML users: try it before they get a key |

### 8.1 Ask Cyfronet first

| Question | If yes | If no or unknown |
|---|---|---|
| Is there STS (`AssumeRole`), on a patched Ceph (19.2.6 / 20.2.4 or later)? | Nothing changes on the day. Later it would allow short-lived keys per table: a change of the warehouse profile and of Trino's catalog, to be tested first. | The setup below, as it is. |
| Can we have a key that can only read? | Create `lake-s3-ro`, set `readOnlyKey: true`. The weekly compaction (`run-trino-maintenance`) writes through Trino and then fails: decide how it runs before the ingest goes on. Views work with a read-only key. | Trino holds the read-write key. Whoever may query Trino may also delete lake data; the network policies are the only fence. |
| Can the backups have a bucket that the lake's key cannot touch? By their guide every key of a PLGrid group can do everything in all of the group's buckets. | Use it. | A second bucket in the same group protects against mistakes, not against a leaked key. A separate PLGrid grant would. |
| Which bucket names, endpoint and region? | Bucket and key prefix are fixed for good when the warehouse is created. | Do not start. |
| Limits on objects? Their guide recommends at most 50 thousand per bucket and few objects under 1 MB. | | WAL archiving alone writes up to 288 small files a day per database (one every 5 minutes): about 9,000 for `catalog` in its 30 days. |
| When does the grant end, and who renews it? Writes stop at the end of a grant (at most 365 days). | **2026-12-22 to 2027-05-27**; the owner extends it. 30 days after the end Cyfronet deletes everything. `PLGridGrantEnds` (platform repository, `addons/cluster-manifests/grant-end-alert.yaml`) says so every Monday from 2027-04-26 on: change the dates there after an extension. | See 8.4: a database whose WAL cannot be archived fills its disk. |

### 8.2 The lake

Steps 1–5 change nothing that runs. Each step's check has to pass before the next.

**1. Bucket and key** — owner, in Cyfronet's panel. One bucket for the lake, one
for the backups.

**2. Key into the store** — whoever holds the key:

```bash
hack/s3-key.sh put lake-s3
```

It asks for both parts, refuses spaces, and writes the key to no file, history or
command line.

- Check: it says how long the two parts are. Compare with what Cyfronet shows.
- Rollback: delete the Secret. Nothing reads it yet.

**3. Bucket name into Git** — us, pull request: `global.lake.bucket` (and
`endpoint`, `region`, `keyPrefix` if they differ), `enabled` still `false`.

- Check: `helm template` of the compute tier is byte-identical before and after.
- Rollback: revert.

**4. `lakekeeper-pg-encryption` to a place outside the cluster** — owner, **before the
lake holds data**. It encrypts the S3 key inside the `catalog` database. Today it
exists only in this cluster, and is in no database backup; without it a restored
catalog cannot open a single table (tried: `SecretFetchError`).

```bash
kubectl -n eso-secret-source-datalake get secret lakekeeper-pg-encryption \
  -o jsonpath='{.data.encryptionKey}' | base64 -d      # into the password manager
```

(This prints it: on the owner's own terminal only.)

- Check, with the value pasted back from there; both lines have to be equal:
  ```bash
  read -rs k; printf %s "$k" | sha256sum; unset k
  kubectl -n eso-secret-source-datalake get secret lakekeeper-pg-encryption \
    -o jsonpath='{.data.encryptionKey}' | base64 -d | sha256sum
  ```
- Done 2026-12-24: it is also in the platform repository, encrypted (`secrets/escrow/`; `make
  lakekeeper-key-check` compares it with the one in use).
- Rollback: none needed.

**5. Create the warehouse** — us, from a checkout of `main`, with kubectl on the
tenant cluster:

```bash
hack/lake-warehouse.sh ensure    # safe to repeat
hack/lake-warehouse.sh verify    # writes, reads and deletes a small table
```

- Check: `ensure` says `created at s3://<bucket>/<prefix>`. `verify` ends with `OK`
  and says that Lakekeeper has deleted the files. **This is the first contact with
  the real server. If it fails, stop here.**
- `ensure` works but `verify` says the files were not deleted: the server probably
  wants `Content-MD5` on multi-object deletes. Set `global.lake.legacyMd5: true` and
  run both again. (Tried with a server that behaves like that.)
- Rollback: none needed, an empty warehouse is not used by anything. Other settings
  than bucket and prefix are changed by changing Git and running `ensure`. If the
  bucket or prefix was wrong, delete the warehouse and repeat:
  `DELETE /management/v1/warehouse/<id>`, from a pod with the label
  `datalake.agh.edu.pl/lake-client: "true"` in `datalake-storage`. Lakekeeper
  refuses while a table exists or is being removed.

**6. Trino's `lake` catalog** — us, pull request: `global.lake.enabled: true`, and
`test_production_is_pinned_off` in `hack/tests/test_lake.py`. Merging deploys it.
Only after step 5: Trino would start without a warehouse, but not without the keys.

- Check:
  ```bash
  kubectl -n datalake-compute get externalsecret       # landing-ro-and-lake: Ready
  kubectl -n datalake-compute rollout status deployment/trino-coordinator
  hack/lake-warehouse.sh verify --trino
  ```
  The last one reads through Trino what the ingest's library wrote, and fails if
  Trino can write while `readOnlyKey` is true, or cannot while it is false.
- The old pod keeps serving `landing` until the new one is ready, so the node needs
  room for both for a few minutes (2 CPU and 8Gi each). Do not leave it half-way: the
  catalog files are shared, so an old pod that restarts meanwhile would miss the key
  too, and `landing` with it. If the new pod does not get ready, roll back.
- Rollback: set the gate back to `false`. Trino restarts with `landing` alone; the
  warehouse stays.

### 8.3 The database backups

Independent of 8.2. CloudNativePG 1.30 deprecates its built-in object-store backup
(removed in 1.32) and recommends the Barman Cloud plugin, so that is what the
chart uses. `hack/db-backups.sh` does the checking; without arguments it explains itself.

**One directory in the bucket is one unbroken chain.** A base backup can be restored as
far as the WAL files after it go on without a gap. A restore that comes to a gap takes it
for the end, starts the database there and reports success (tried: 5,000 rows instead of
15,200, `archive recovery complete`). Nothing else notices either: PostgreSQL counts WAL
that is thrown away as archived, and Barman calls a base backup complete whose WAL never
arrived. So after every interruption the archive goes on in a **new directory**, and the
render fails if one that is listed under `closed` is used again.

**7. Install the plugin** — platform team, in `cnpg-system`, through their GitOps:
chart `plugin-barman-cloud` 0.9.0 (plugin v0.16.0) from
`https://cloudnative-pg.github.io/charts`. It needs CloudNativePG 1.30 or later and
cert-manager, and it brings a CRD and ClusterRoles, which our AppProject does not
allow us. If the AppProject lists allowed kinds, it must also allow `ObjectStore`
(`barmancloud.cnpg.io`) and `ScheduledBackup` (`postgresql.cnpg.io`).

- Check: `kubectl get crd objectstores.barmancloud.cnpg.io` and the plugin's
  Deployment in `cnpg-system` is available.
- Rollback: remove it, but only while step 9 is not done.

**8. Key and bucket, tried before a database depends on them** — like steps 2 and 3:
`hack/s3-key.sh put db-backup-s3`, then `backups.bucket` in Git with `enabled` still
`false`, then `hack/db-backups.sh try`.

- Check: a WAL file was written, read back and deleted, by the plugin's own image.
- Rollback: delete the Secret, revert.

**9a. The sidecars** — us, pull request: `backups.enabled: true`, and the pin in
`hack/tests/test_backups.py`. **This restarts every instance of both databases, the
primary last**, and the collector writes to one of them: choose a quiet hour. There is
no switchover: the primary is stopped and recreated on its volume, and its database is
away meanwhile (`primaryUpdateMethod` is left at its default, `restart`). On 2026-12-22
the operator logged `Restarting primary instance without a switchover first` for both;
`catalog` was healthy again after 3 min 17 s, `landing` after 76 s. Nothing is archived
yet, and `WALArchivingOff` says so from now on. If the key is missing, Argo CD stops
before it touches the databases.

- Check: `hack/db-backups.sh status` says `OFF` for both, and every instance has the
  sidecar:
  ```bash
  kubectl -n datalake-storage get pod -l cnpg.io/podRole=instance \
    -o custom-columns='POD:.metadata.name,SIDECARS:.spec.initContainers[*].name'
  ```
- Check that **the programs** that write came back: `make status` in cern-jobs-collector
  (`mlclient.md`): the newest report is seconds old, and no pod of the new collector has jobs
  waiting. It keeps what it hears while the database is away and writes it afterwards: do
  not restart it then. (MLClient, where it runs, does not reconnect by itself; it is
  restarted after a minute without new rows.) `catalog` waits up to three minutes for its
  clients before it stops.
- Argo CD gives a sync up while a database is restarting. It tries again, and 9b is
  a new commit in any case: that is why these are two merges.
- Rollback: `backups.enabled: false`. That restarts every instance once more.

**9b. The archiving** — us, pull request: `directory: landing` and `directory: catalog`.
This restarts nothing. Then, for each:

```bash
hack/db-backups.sh verify catalog
hack/db-backups.sh verify landing
```

- Check: both end with `can be restored from`. `verify` waits for Argo CD and for the
  first base backup, has the database finish another WAL file, and then looks into the
  bucket whether there is an unbroken way from the one to the other. **Until it says so
  there is no backup**, whatever else looks green. It can be started again at any time.
  The first base backup usually does not pass: it begins at the last checkpoint, before
  the first file of the archive. `verify` then asks for newer ones, up to three times
  (2026-12-22: `catalog` needed one, `landing` two). Each first waits for the replica's
  checkpoints: up to ten minutes on `catalog`, up to an hour on `landing`
  (`checkpoint_timeout` 30min).
  `DatabaseHasNoBackup` fires until the first base backup is complete.
- Check the metrics: in Prometheus none of the backup alerts is pending after an hour.
  They were written from the sources and have never seen the live metrics;
  `DatabaseBackupNotMonitored` fires if one of them does not exist.
- Rollback: 8.4.

**10. Restore once** — us. A backup that was never restored is a guess. Restore
`catalog` next to the real one, look at it, delete the copy:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy   # the namespace denies everything else, the operator included
metadata: {name: catalog-restore, namespace: datalake-storage}
spec:
  podSelector: {matchLabels: {cnpg.io/cluster: catalog-restore}}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector: {matchLabels: {cnpg.io/cluster: catalog-restore}}
        - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: cnpg-system}}
          podSelector: {matchLabels: {app.kubernetes.io/name: cloudnative-pg}}
      ports: [{port: 5432, protocol: TCP}, {port: 8000, protocol: TCP}]
---
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata: {name: catalog-restore, namespace: datalake-storage}
spec:
  instances: 1
  imageName: <the image of the `catalog` Cluster>
  storage: {size: 10Gi, storageClass: cinder-perf}
  affinity:   # as on `catalog`
    nodeSelector: {pool: db}
    tolerations: [{key: dedicated, operator: Equal, value: database, effect: NoSchedule}]
  resources: {requests: {cpu: 250m, memory: 512Mi}, limits: {memory: 1Gi}}
  bootstrap: {recovery: {source: origin}}
  externalClusters:
    - name: origin
      plugin:
        name: barman-cloud.cloudnative-pg.io
        # both as `kubectl -n datalake-storage get objectstore` shows them
        parameters: {barmanObjectName: backup-catalog, serverName: catalog}
```

- Check: the cluster becomes healthy, and
  `kubectl -n datalake-storage exec catalog-restore-1 -c postgres -- psql -d lakekeeper -Atc 'select warehouse_name from warehouse'`
  prints `default`.
- Clean up: delete the Cluster and the NetworkPolicy. `cinder-perf` keeps volumes:
  the released PersistentVolume has to be deleted too, with the owner's consent.

### 8.4 When S3 refuses writes

`docs/runbooks/volume-full.md`: how much time there is, the stop that `wal-guard` makes by
itself or you with `hack/db-backups.sh stop`, starting again, and a volume that is full
already.

If the script cannot be used, this is the heart of the stop, for the store that
`kubectl -n datalake-storage get cluster catalog-b -o jsonpath='{.spec.plugins[0].parameters}'`
names (`barmanObjectName`; the schedule is called like `serverName`):

```bash
kubectl -n datalake-storage patch scheduledbackup <serverName> --type=merge -p '{"spec":{"suspend":true}}'
kubectl -n datalake-storage patch objectstore <barmanObjectName> --type=merge \
  -p '{"spec":{"configuration":{"wal":{"archiveAdditionalCommandArgs":["--version"]}}}}'
```

A closed directory can be restored until the moment noted beside it in `values.yaml`.
Nothing deletes it: remove it from the bucket when its `retention` has passed, with the
owner's consent.

**What not to do.** `isWALArchiver: false` changes nothing: CloudNativePG goes on
calling the plugin. `backups.enabled: false`, `enabled: false` on the plugin and the
annotation `cnpg.io/skipWalArchiving` restart the database, on a disk that is nearly
full.

**To have no backups for longer**, on purpose: `directory: ""` in Git and the old directory
under `closed`. `WALArchivingOff` fires for as long as it is so.

### 8.5 Changing a key

The old key stays valid until everything is proven to use the new one.

1. Owner: a second key in Cyfronet's panel.
2. `hack/s3-key.sh put lake-s3`
3. `hack/lake-warehouse.sh rotate-keys` — Lakekeeper tries the new key first and keeps
   the old one if it does not work.
4. `hack/s3-key.sh sync lake-s3` — waits until the Secrets of Trino and the ingest
   have the key that is in the store, and only then restarts Trino, which reads it when
   it starts. It names an ingest that is still running with the old key: let it finish.
5. `hack/lake-warehouse.sh verify --trino`
6. If the same key is used for more than the lake, change those too before anything is
   revoked. **On 2026-12-22 one key served all of it**: `lake-s3`, `db-backup-s3`, and the
   control plane's snapshots, whose copy no script knows:
   `kubectl -n kube-system edit secret etcd-s3-config` (`etcd-s3-access-key`,
   `etcd-s3-secret-key`, base64), then on the server
   `sudo k3s etcd-snapshot save --etcd-s3 --etcd-s3-config-secret etcd-s3-config`.
7. Owner: revoke the old key. Then step 5 again.

`lake-s3-ro`: `put`, `sync`, `verify --trino`, revoke, `verify --trino`.

`db-backup-s3`: `put`; `hack/db-backups.sh try` tries the new key without a database;
`hack/s3-key.sh sync db-backup-s3` waits for the Secret and for the sidecars' 10-second
memory of it, then runs `verify` for both databases; revoke; `verify` again, which is the
real proof.

### 8.6 Recovery

**A dropped table** keeps its files for `global.lake.softDeleteDays` (30) and can be
brought back: `GET deleted-tabulars`, then `POST deleted-tabulars/undrop` with
`{"targets":[{"type":"table","id":"<id>"}]}`, both under
`/management/v1/warehouse/<warehouse id>/`.

**A lost database** comes back as a new Cluster under a **new name** (`catalog-b`), made
from the old one's directory. Nothing has to be deleted first and nothing done on the
Argo CD hub; every client follows, because all addresses and password Secrets carry the
name. The old Cluster stays (`Prune=false`), cut off by its missing network policy.

1. If the whole Kubernetes cluster was lost: `lakekeeper-pg-encryption` back into the
   store first, from the copy of step 4.
2. What is there: `hack/db-backups.sh chain`. For every directory it names the base
   backups and the WAL file up to which each can be restored; `closed` in
   `envs/prod/storage/values.yaml` says why a directory ended and when. CloudNativePG
   takes the newest base backup of the directory. If that one is `NOT USABLE`, or there
   is none yet, take the directory before it (`--source` in point 4).
3. If the old primary still runs, `hack/db-backups.sh verify catalog` saves its last WAL.
   Then the space: the new Cluster needs all its volumes **beside** the old ones, 20 GB for
   `catalog`, 300 GB for `landing`. On 2026-12-23 the project had 86 GB free of 2,000
   (`openstack limits show --absolute`), so for `landing` either the old Cluster has to go
   first, or the new one starts with a smaller `landingDb.storageSize`: 25Gi hold what it has
   today many times over.
4. `hack/recover_database.py catalog`, look at the diff, `make lint`, pull request, merge.
   For `landing` also `PG_URL` in the remote Secret `ingest-env`, once the ingest is on.
5. Check: the new Cluster is healthy; `hack/db-backups.sh verify catalog`;
   `hack/lake-warehouse.sh verify --trino`; for `landing`, the collector (step 9a).
6. The old Cluster and its volumes: section 3, point 3, with the owner's consent, and
   soon if its primary still runs: it cannot archive any more, so its disk fills up.
   Git no longer names it, so it is deleted by hand and stays deleted. Its volumes
   would outlive it (`Retain`): switch them to `Delete` **first**, then delete the
   Cluster. The old `catalog` was removed this way and left no volume behind.
   ```bash
   OLD=<the old Cluster>   # never the name in values.yaml: that is the live database
   for v in $(kubectl -n datalake-storage get pvc -l cnpg.io/cluster=$OLD \
       -o jsonpath='{.items[*].spec.volumeName}'); do
     kubectl patch pv "$v" -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
   done
   kubectl -n datalake-storage delete cluster.postgresql.cnpg.io "$OLD"
   ```
   `restoreFrom` in `envs/prod/storage/values.yaml` may stay; it only counts when a
   Cluster is created.

**Rehearsed on 2 January 2027, beside the running catalog:** recovered from `catalog-b-19` to the end of its change log in 53
seconds, a second Lakekeeper on it within 10 more. All ten tables of `alice` stood at the same metadata files as in the
running one; of the four large ones every file was in the bucket in its right size, and rows, sum, smallest and largest
`job_id` were those of Trino at the same snapshots (54 million rows), every column read. Three things for whoever does it
by hand:

- the recovery has to name the directory **in use** (`backups.catalog` in `envs/prod/storage/values.yaml`), not the one that
  the running Cluster's `externalClusters` names: that is where it once came from. `hack/recover_database.py` takes the right one;
- **without `lakekeeper-pg-encryption` the catalog opens no table** ("Error fetching secret"): step 4 of 8.2;
- a trial beside the real one: no archiver (`isWALArchiver: false` and no `plugins`), no `retentionPolicy`, Lakekeeper's three
  `LAKEKEEPER__TASK_*_WORKERS` at 0 and a network policy that keeps it from S3, or it may clean up in the real lake.

The steps above with `hack/recover_database.py`, the clients' change to the new name included, were rehearsed on 23 December 2026
(`closed` in `envs/prod/storage/values.yaml`), with a lake that was still small. Not rehearsed: a catalog taken back by days.

**The catalog's indexes and the image.** Seven of them are sorted by the image's ICU
library. After a change of the image's Debian release, and after a restore of `catalog` to a
moment before one (the last: 2026-12-23, 05:33 UTC), they have to be rebuilt **before
Lakekeeper uses them**, or it may miss names and create them twice. Argo CD undoes a scale
to 0, so the database keeps it out; the superuser still gets in:

```bash
P=$(kubectl -n datalake-storage get cluster.postgresql.cnpg.io catalog-b -o jsonpath='{.status.currentPrimary}')
db() { kubectl -n datalake-storage exec "$P" -c postgres -- psql -U postgres -d lakekeeper -v ON_ERROR_STOP=1 "$@"; }
db -c 'ALTER DATABASE lakekeeper CONNECTION LIMIT 0' \
   -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'lakekeeper'"
# ... the new image, or the restore; ask for $P again afterwards ...
db -c 'REINDEX DATABASE lakekeeper' -c 'ALTER COLLATION public.case_insensitive REFRESH VERSION'
db -c 'ALTER DATABASE lakekeeper CONNECTION LIMIT -1'
kubectl -n datalake-storage rollout restart deployment/lakekeeper
hack/lake-warehouse.sh verify --trino
```

If the REINDEX fails, leave the limit at 0: a unique index then has two equal names.
**Load a new image on all nodes before the merge**: on that day 230 MB took up to eleven
minutes, and the primary would have waited for it while stopped. With the image there it was
away for 17 seconds.

The passwords need no attention. The restored database has the old ones, but
CloudNativePG sets the owner's to that of the new Secret as soon as the primary runs,
because the recovery names `database` and `owner` (`instance_controller.go`,
`refreshCredentialsFromSecret`; the same is why `landing-mon-user` works).

**Under its own name** it needs a hand on the hub, and nobody has tried it. Argo CD does
not make a deleted Cluster again while its last sync of the same commit has failed, and
it fails while the Cluster is broken. If it has to be:

1. Merge `restoreFrom`, a new `directory` and the `closed` entry. CloudNativePG accepts
   that on the existing Cluster and ignores `restoreFrom` there. Never the other way
   round: a Cluster deleted first may come back empty within seconds.
2. Delete the Cluster and wait until
   `kubectl -n datalake-storage get pod,pvc -l cnpg.io/cluster=catalog` is empty.
3. On the hub, if the operation is still running:
   `argocd app terminate-op datalake-storage` (*Terminate* in the UI). Then
   `argocd app sync datalake-storage`. With kubectl alone the operation has to carry the
   sync options itself; it does not take them from the Application:
   ```bash
   kubectl -n argocd patch applications.argoproj.io datalake-storage --type merge \
     -p '{"operation":{"initiatedBy":{"username":"recovery"},"sync":{"syncOptions":["ServerSideApply=true"]}}}'
   ```

A `catalog` restored to an earlier moment also needs the data files of that time, and the
weekly maintenance deletes replaced ones after 7 days: further back, single tables may be
unreadable (for 30 days more they can be brought back: `lake-versioning.md`).

**After every recovery of `catalog`, to the end of the log too: the ingest.** Its position
stands in the lake's bucket, the tables stand in the catalogue. A catalogue that went back
lacks what was loaded since that moment, and the ingest does not notice: the next nights
succeed without loading it again. As a step of its own, tell whoever keeps the pipeline
(`AGENTS.md`) and run one nightly by hand, from the commit that is deployed and not beside
the scheduled one (02:00 UTC):

```bash
# INGEST_REREAD_SINCE: the moment recovered to, LESS ONE DAY. UTC, written without Z. Recovered to the end of the log:
# the time the database was lost. `recover_database.py catalog` prints the line with the value filled in.
hack/try-ingest.sh -e INGEST_REREAD_SINCE=2027-01-02T11:00:00 run-nightly
hack/try-ingest.sh -e INGEST_REREAD_SINCE=2027-01-02T11:00:00 run-texts
```

If no nightly had succeeded in the day before that moment, count from the last one that
had. A longer window only costs time: a row read twice replaces itself. It brings back
everything `landing` still holds, **not what is older than its 14 days**.

Whether anything is missing: Q1 to Q3 below, one or all three with
`hack/trino.sh <<'SQL' ... SQL`
(5 to 20 seconds each; they read `landing`). Ask them **before the run and after it**: they
go by the clock and not by the lake's last commit, so they see the hole right after the
recovery. After the run every `missing` has to be 0.

```sql
-- Q1 to Q3 go by the clock: "due" is the scheduled load that has to be over by now (02:00 UTC, deadline 6 h: from 08:00 on
-- today's, before that yesterday's), less 15 minutes. NOT by the lake's last commit: after a restore that is the old one.
-- Q1 jobs that load had to bring: missing, with another status, or older than in landing
WITH due AS (SELECT date_trunc('day', CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - INTERVAL '8' HOUR) + INTERVAL '105' MINUTE AS began)
SELECT count(*) AS quiet, count_if(l.job_id IS NULL) AS missing, count_if(l.job_id IS NOT NULL AND l.status IS DISTINCT FROM p.status) AS other_status, count_if(l.last_update < p.last_update) AS lake_older
FROM landing.public.job_info p CROSS JOIN due LEFT JOIN lake.alice.job_info l ON l.job_id = p.job_id WHERE p.last_update < due.began;

-- Q2 traces of jobs that ended a day before that load
WITH due AS (SELECT date_trunc('day', CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - INTERVAL '8' HOUR) + INTERVAL '105' MINUTE AS began)
SELECT count(*) AS a_day_old, count_if(l.job_id IS NULL) AS missing FROM landing.public.trace p CROSS JOIN due LEFT JOIN lake.alice.trace l ON l.job_id = p.job_id WHERE p.laststatuschangetimestamp < to_unixtime(with_timezone(due.began, 'UTC') - INTERVAL '1' DAY) * 1000;

-- Q3 descriptions of jobs quiet since a day before that load
WITH due AS (SELECT date_trunc('day', CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - INTERVAL '8' HOUR) + INTERVAL '105' MINUTE AS began)
SELECT count(*) AS a_day_old, count_if(l.job_id IS NULL) AS missing FROM landing.public.mon_jdls p JOIN landing.public.job_info j ON j.job_id = p.job_id CROSS JOIN due LEFT JOIN lake.alice.mon_jdls_parsed l ON l.job_id = p.job_id WHERE j.last_update < due.began - INTERVAL '1' DAY;
```

### 8.7 Not on S3 day: the ingest

On in production since 2026-12-22. On a new installation `ingest.enabled` stays
`false` until all of this is true:

- `images.ingest` points to an image built from a `main` that has the ingest fixes
  (pull request #8, merged 2026-12-22) **and** the `apply-views` change that came with
  this section. The image pinned before that is the old one: its retention deletes the
  only correct job statuses from the landing database.
- `hack/db-backups.sh verify landing` says that it can be restored, and a restore has
  worked (steps 9b and 10): retention deletes.
- If Trino has the read-only key: there is another way to run the compaction.
- The remote Secret `ingest-env` exists, with `PG_URL`; the S3 key is not in it,
  that comes from `lake-s3`. Everything else is in Git, `ingest.settings` in
  `envs/prod/orchestration/values.yaml`: `S3_BUCKET` is `<bucket>/<keyPrefix>`,
  both parts, and bucket, endpoint, region and warehouse are those of
  `global.lake` in the compute chart.

Switch `ingest.allowUnseenFields` on with it. The first nightly then also creates the
consumer's views, although on an empty lake most rare JDL fields have no column yet:
those are served as NULL, named in the log, and picked up the night after they first
appear. What a view has once served never turns back into NULL; the nightly fails
instead, as it does for a missing table, a missing column that is not a JDL field, a
field that every JDL has, or values that dlt put aside because their type did not
fit. **Switch it off again when the log names no field any more.** `apply-views
--strict` stays the gate for the cutover of the ML consumer.

### 8.8 What was tested, and what only the real server can show

Tested 2026-12-22 with release binaries, no cluster: Lakekeeper 0.12.2, SeaweedFS
4.59 as the S3 server, PostgreSQL 16.16, Trino 480 (on Java 25) started with the
catalog files this chart renders, pyiceberg 0.11.1, and Barman 3.20.1 with the boto3 of
the plugin's image. That covers 8.2, the key changes, a read-only, a wrong and a
missing key, the views from the first night on, a dropped table brought back, and
Lakekeeper started on a restored `catalog`.

**The whole life of a backup** was rehearsed with the scripts as they are, a real
Kubernetes API server (1.36) with the real CRDs, and the plugin's own archiving code as
PostgreSQL's `archive_command`: on, an S3 that answers every write with 403, the stop,
Argo CD's server-side apply against it, more writes, the stop in Git, on again in a new
directory, more writes, the Cluster lost, recovery under a new name, its own backups
verified. The contents were the same to the last row. Small programs stood in for the
rest: Argo CD (render, server-side apply in waves, prune), CloudNativePG, External
Secrets and the kubelet. The changes of
the Cluster went through CloudNativePG's own webhook code, and the plugin's own code
gives the same pod in every state.

What the clients send, recorded in front of the server: pyiceberg, Barman and Trino no
checksum headers on uploads, Trino in signed chunks (`aws-chunked`), Lakekeeper
`x-amz-checksum-crc32` on every upload. With a server that demands `Content-MD5` for
multi-object deletes, Lakekeeper needs `legacyMd5` and Barman deletes one by one
instead. With a host name instead of an address, pyiceberg, botocore and Barman still
use path-style; Lakekeeper and Trino are told to.

**On the real system**, the same evening:

- The bucket, the warehouse, pyiceberg, Trino's reads and writes and its compaction work
  with Cyfronet's S3 and static keys, and so does DuckDB (`tools/extract_training_data.py`).
- Both databases were restored from S3 beside the originals and compared: `catalog` in 80
  seconds, every table equal; `landing` in under five minutes, 84,503 JDLs and 54,369
  traces equal. Backups go on after the plugin's certificates were renewed by force.
- The ingest was killed halfway and between writing and committing, tables were dropped
  and brought back, rows deleted and repaired, the lake wiped and loaded again.
- An alert fired for the first real failure, nine minutes after it.
- Two control-plane snapshots were downloaded from S3 and unpacked with `etcdutl`.

**The control plane** was rebuilt from such a snapshot on 2026-12-22, not on the real
system: the same k3s in a sealed container. 17 seconds for the restore, 18 for the
start, every Secret readable (platform repository, `docs/CONTROL-PLANE-RESTORE.md`).

**The recovery of 8.6**, on 2026-12-23 at 02:51 UTC: `catalog` with
`hack/recover_database.py` as written. 96 seconds from the new Cluster object to two
healthy instances, 300 of 300 rows, 40 of 41 tables identical (`endpoint_statistics`
goes on counting). Lakekeeper followed by itself, and the old Cluster stayed cut off.

**Not tried:** a new machine in place of the control plane's, and the other nodes coming
back to it; `hack/recover_database.py` for `landing`; the emergency stop on the real
cluster; Barman's deletion of expired backups (first due after 7 days:
`OldBackupsNotDeleted` watches it).

### 8.9 A new version of Lakekeeper

Its first start changes the database, and there is no way back by reverting: the old
version's migration job refuses the new schema (`migration ... was previously applied but
is missing`). The way back is the database as it was before, and
`hack/recover_database.py` restores a directory to its **end**. So the directory has to end
before the new version starts:

1. **A merge of its own**: a new `directory` for `catalog`, the old one under `closed`. It
   restarts nothing. Then `hack/db-backups.sh verify catalog` until it says `can be restored
   from`, and `hack/db-backups.sh chain <the old directory>`: its newest base backup must be
   usable.
2. **The new version**, while no nightly runs (`kubectl -n datalake-orchestration get
   workflows`). No catalog for about a minute: the old Lakekeeper stops at once
   (`strategy: Recreate`), the migration took two seconds on a copy of 12 MB.
3. Check: `/management/v1/info` names the new version, `hack/lake-warehouse.sh verify --trino`.

**The way back**, as one pull request:

```bash
git revert <the commit of the new version>      # not the one of the new directory
hack/recover_database.py catalog --source <the old directory> --why "back to the old Lakekeeper"
```

It makes a new Cluster with two new volumes of 10 GB, as in 8.6, and a minute and a half
later the old Lakekeeper has its old database. Commits to the lake from after the change are
gone from the catalog, but dlt's own record of what it has loaded is not in the catalog and
does not go back. So if a nightly has run in between:
`hack/try-ingest.sh -e INGEST_REREAD_SINCE=<a day before the change> run-nightly`, and the same with `run-texts`.

**0.12.2 to 0.15.3**, tried on a copy on 2026-12-23: the rows of all tables that describe the
lake unchanged (`warehouse`, `task` and `task_log` get new columns; those were not compared
one by one), and the same answers for every table and view (0.15 no longer sends empty
`storage-credentials`, nor storage settings with a view). It has to come **before** PostgreSQL 17 or newer: `pg_upgrade`
cannot recreate a trigger of 0.12.2 (`BEFORE trigger's WHEN condition cannot reference NEW
generated columns`), which 0.13 replaced.

### 8.10 A new major version of PostgreSQL

CloudNativePG does it in place when the image changes: it stops all instances, runs
`pg_upgrade --link` on the primary's volume, starts it, **throws the replicas and their
volumes away** and clones new ones. Only between images of the same Debian release. The
result is another database system: a new identifier, timeline 1, no way to restore across
the change. So the backup directory changes in the same merge.

**Before the merge**, for `DB=catalog` (`landing`) and `C=catalog-b` (`landing`):

1. A base backup (`Backup`, method `plugin`) and `hack/db-backups.sh verify $DB`,
   **directly before the merge**: PostgreSQL's last WAL file, written while it stops,
   already goes to the new directory (seen twice), so the old one ends one file earlier.
2. The new image on every node with `pool=db`: the database is away while it is pulled.
3. The replicas' volumes. `cinder-perf` keeps volumes, so without this the old ones stay
   beside the new ones: 10 GB for `catalog`, 200 GB for `landing`, which the quota does not
   have. **Never the primary's.**
   ```bash
   P=$(kubectl -n datalake-storage get cluster.postgresql.cnpg.io $C -o jsonpath='{.status.currentPrimary}')
   for claim in $(kubectl -n datalake-storage get pvc -l cnpg.io/cluster=$C -o name | cut -d/ -f2 | grep -vx "$P"); do
     kubectl patch pv "$(kubectl -n datalake-storage get pvc $claim -o jsonpath='{.spec.volumeName}')" \
       -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'
   done
   ```
4. No nightly running, and no volume of the project between two states
   (`openstack volume list`): the primary's volume may move to another node twice.

**After it:**

1. `kubectl -n datalake-storage exec $P -c postgres -- psql -Atc 'select version()'`.
2. The clones wait for a checkpoint, on `landing` up to an hour:
   `kubectl -n datalake-storage exec $P -c postgres -- psql -c checkpoint`.
   A base backup waits for one too, **on the replica it is taken from** (`.status.instanceID`): one on the primary
   does not help it. `immediateCheckpoint` in the ObjectStore does, since 2026-12-25.
3. `hack/db-backups.sh verify $DB`. If there is no ScheduledBackup of the new name, Argo CD
   gave up the sync during the restart: sync `datalake-storage` once more on the hub (8.6).
   Until `verify` is content there is no backup.
4. `catalog` only: its extensions, `psql -d lakekeeper -f
   /var/lib/postgresql/data/pgdata/update_extensions.sql` in the primary's pod.

**If `pg_upgrade` fails**, the Cluster stays without an instance until somebody acts. The
old data are untouched, and with the old image back in Git the operator starts the old
version again (seen to begin; a volume that could not be attached kept it from finishing).
**Once it has succeeded there is no revert**; the way back is
`hack/recover_database.py $DB --source <the old directory>` together with the old image.

**16 to 19**, tried on copies on 2026-12-23: `catalog` through this chart, about 100 seconds
without a database once it had stopped; every table equal; the new directory restored into
another Cluster, equal. `landing` with `pg_upgrade` by hand (2.6 GB, 8 seconds), its three
tables equal row by row, then the ingest, Trino and the collector's driver on it.

**`landing` for real, 2026-12-25** (8.5 GB): asked to stop at 05:15:17.867 UTC, first answer about 80 seconds later;
72.2 seconds between two writes of a program that tries again by itself, 2 min 40 s for the collector, which restarts.
All three instances at 05:19:51. 2,024,288 quiet jobs compared before and after: none missing. The first base backup
took until 05:48:13, 23 minutes of it waiting for the checkpoint of point 2.

### 8.11 Settings that need a restart, and checksums, in one interruption

`landing` on 2026-12-27: `shared_buffers` 8 GB, `max_connections` 250, checksums. **Between one and two
minutes without a database.** Tried on 2026-12-26 with 46 connections open, on three instances of 7 GB:
68 s, of which stopping 9 (a fence does not wait for `smartShutdownTimeout`), `pg_checksums` 47 with all
three on one volume, starting 11. Alone on its volume it takes 3.6 s for every GB, so 15 GB are about 75 s
in all [calculated], two minutes if the volumes are as slow as that one. The collector's own restart comes
on top.

**Checksums:** a damaged page is noticed when it is read, instead of being served and copied into
every backup. New databases have them since PostgreSQL 18, ours began on 16, and an upgrade keeps the
old state (`show data_checksums`). PostgreSQL 19 switches them on only while it is stopped: "the same
operation must be executed on every node in a replicated cluster before the cluster is restarted"
([28.2](https://www.postgresql.org/docs/19/checksums.html)). CloudNativePG 1.31 has a setting for new
Clusters only. So all instances are fenced once, which keeps their pods and volumes.

**When.** Right after a run of `wal-guard` (every five minutes); not from 00:00 to 03:00 UTC (base
backups, nightly), not on Sunday from 12:00 (maintenance). While all are fenced `wal-guard` misses a
metric, says FAIL and changes nothing. No alert fires before 15 minutes. Tell whoever owns the
collector.

**Do not begin** if one of these is true:

- `hack/db-backups.sh verify landing` is not content, or WAL files are waiting (`hack/db-backups.sh status`)
- `hack/db-checksums.sh look landing <primary>` refuses: it wants all instances ready and streaming,
  no pod that waits for memory, no base backup and no Workflow running
- `verify` of the night before is still running
- somebody still reads `landing` for an evaluation: on the 27th the collector's owner, from 01:00 UTC on
- a node with `pool=db` is not Ready or is to be replaced, or a volume is between two states
- a node with `pool=db` has less than 6 GiB of memory left to promise (`kubectl describe node`, Allocated resources)
- the Application `datalake-storage` is not Synced and Healthy, or somebody is about to merge

| | Do | Look before going on | Back |
|---|---|---|---|
| 1 | **Write down the primary.** Merge: more memory, `effective_cache_size`, `resourcesUpdateStrategy: inPlace`, `primaryUpdateStrategy: supervised`. Nothing restarts | in each instance `cat /sys/fs/cgroup/memory.max` says 21474836480; no pod is new; no pod has the condition `PodResizePending` (`kubectl describe pod`): **if one has, stop here,** with step 2 it would be killed for memory | revert everything but `supervised`: the copies are made anew, the primary keeps its memory and waits |
| 2 | Merge: the parameters, **directly before step 3.** The copies restart one after the other, about 40 s | `look`: the primary is the one you wrote down and still has 2GB and 100, the copies 8GB and 250. **Another primary: stop,** it runs with the new values already, on a new timeline and without checksums | revert: the copies restart once more, the primary has never changed |
| 3 | **`EXPECT_SERVER=https://192.168.102.22:6443 hack/db-checksums.sh enable landing <primary>`**; it refuses another cluster | what it prints at the end: `on`, 8GB, 250 on every instance, 2 of 2 streaming. Then all who write: `job_info`, `trace`, `mon_jdls`, `job_status_changes`, `job_counts` | `hack/db-checksums.sh disable landing <primary>`. It takes back the checksums only |
| 4 | A base backup, below, about 6 minutes, then `hack/db-backups.sh verify landing`. Merge: `primaryUpdateStrategy: unsupervised`; `resourcesUpdateStrategy: inPlace` stays | in `verify`'s list the NEWEST backup says "usable, without a gap to the newest WAL file" (`verify` alone is content with an older one); the Application is Synced and Healthy; nothing restarts | |

- **From 2 to 3 the Application is Degraded,** and its sync may be reported as failed: that is how Argo
  CD reads "Waiting for user action". Do not leave it like that for long, and merge nothing else.
- **Three numbers before the interruption, the same three after it:** rows of `job_info`, rows of `trace`
  and the newest `last_update`. The first two may only have grown, the third goes on when the collector is back.
- **No merge at all between fencing and lifting.** Argo CD leaves the annotation alone, also when it
  applies the Cluster anew (both tried), but nothing should move in that minute.
- **The latest point to turn back without loss:** any. While all are fenced nothing is written. What
  cannot be taken back cheaply is 250 connections, once the primary has run with them: going down is
  another interruption (18 s; the operator takes the primary first), and a restore to a moment in
  between needs 250 in its Cluster or stops for good with "recovery has paused" (all three tried).

**What the script does:** a checkpoint; the annotation `cnpg.io/fencedInstances=["*"]`, which stops all
instances and keeps their pods and volumes; `pg_checksums` on each; the annotation away. It lifts the
fence only if every instance is still down, no `pg_checksums` runs any more and each says checksum
version 1. Otherwise it leaves the database down and fenced, which is the safe state, and says why;
**start it again with the same words,** it goes on where it was. If the connection breaks, `pg_checksums`
goes on in the pod: the script sees that and waits for you to start it again later.

**THE PHASE SAYS "Cluster in healthy state" ALL THE TIME, ALSO WITH NO DATABASE RUNNING. LOOK AT THE
READY INSTANCES:**

```bash
kubectl -n datalake-storage get cluster.postgresql.cnpg.io landing -o jsonpath='{.status.readyInstances} ready, primary {.status.currentPrimary}{"\n"}'
```

3 again after about 10 s. **IF NOT AFTER A MINUTE, NOTHING WILL HAPPEN BY ITSELF** (the script says so
after 90 s): an instance whose PostgreSQL fails to start after a fence waits for up to an hour (`startDelay`) and hears nothing
meanwhile, neither that the cause is gone nor another fence. There is no failover either. Why it
fails: `kubectl -n datalake-storage logs <pod> -c postgres --tail=50`. Remove the cause, then delete its pod.

- A copy: back 20 s later, nobody notices.
- The primary: a copy takes over at once. That is a new timeline: the next nightly reads three days
  again, and the old change log stays in S3 (`hack/db-backups.sh old-wal`).

**If the fence disappears while `pg_checksums` runs:** PostgreSQL starts under it (tried: both ran for
24 s), and "data loss may occur" (its documentation). `pg_checksums` still says "Checksums enabled in
cluster"; the server says `off`. The script notices and says "THE FENCE IS GONE". Until the next
checkpoint the control file also says "shut down", so that a crash would skip recovery: at once
`psql -c checkpoint` on the primary. Then trust none of the volumes, and restore into a new Cluster
(8.6; one instance at first, the volume quota has no room for three) **to the moment before the
interruption began,** not to the end of the change log: a damaged
page that was changed afterwards is in the log as well. This follows from the documentation, the
restore was not tried.

**The base backup of step 4,** with a fixed name, so that a second try cannot make a second one:

```bash
kubectl apply -f - <<'Y'
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata: {name: landing-with-checksums, namespace: datalake-storage}
spec: {method: plugin, cluster: {name: landing}, pluginConfiguration: {name: barman-cloud.cloudnative-pg.io}}
Y
kubectl -n datalake-storage get backup.postgresql.cnpg.io landing-with-checksums   # until it is "completed"
```

**Restores** need nothing new: same directory, same identifier, same timeline, and the ingest reads
nothing twice. From a base backup made before the interruption the restored database has no checksums,
from one made after it it has. Both were restored up to the newest row.

**`catalog`** (its Cluster is `catalog-b`) needs no merge, only step 3 and a base backup:
`hack/db-checksums.sh enable catalog <primary>`, then the Backup above with `catalog-b` in both places
where it says `landing`, and `hack/db-backups.sh verify catalog`. 7.4 s without a database, tried on a
restored copy with a real Lakekeeper beside it, which stayed up and answered all the time. It is restarted
after 25 s without an answer.

**Cost of the checksums,** beside five times today's load, on and off in turns: nothing measurable on
writes; reading 23 GB from disk took 47.1 instead of 45.9 s.

**What was tried and rejected, 2026-12-25.** One copy after the other, then a switchover: 14 s, but if
the primary dies while only the copies have checksums, `pg_rewind` gives it the new primary's control
file. It then said `on` with 3,071 wrong pages, every read of them failed, `pg_checksums --enable`
refused, and the Cluster was "healthy". A new Cluster by import: 8.5 minutes for 6.8 GB, another
identifier, everything read again, 300 GB of volumes. A guard of our own that kept PostgreSQL from
starting: it did what is written in capitals above.

## Trino sizing note (resolved, kept for history)

The kind harness pins Trino chart 1.40.0/appVersion 476 because the kind
host's virtualized CPU lacks AVX2/BMI2 (x86-64-v3). Real compute-tier nodes
(`ccs1.large`) are confirmed x86-64-v3, so `envs/prod/compute` pins the
newest chart (since 2026-12-23 1.45.0/appVersion 484) directly — this was resolved
during Plan 5 Task 2, not deferred. No further re-evaluation needed unless the
platform changes the compute node flavor.
