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
the ingest CronWorkflows (gated off, §8) and their namespaced RBAC; hand-authored `PrometheusRule`/`PodMonitor`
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

### 3a. The old `mon-data` / `lakekeeper-db` Clusters (renamed 2026-12-22)

The storage tier's two CNPG `Cluster`s are named by one value each
(`landingDb.name`, `lakekeeperDb.name` in `envs/prod/storage/values.yaml`),
and production now uses **`landing`** and **`catalog`**. The previous
`mon-data` and `lakekeeper-db` objects exist on the production cluster, are
broken, and their deletion needs the owner's consent; new names let the
deployment create fresh clusters beside them instead of adopting broken
ones. What to expect, and not to "fix":

- The old `Cluster` objects are no longer in the rendered manifest. They
  carry `Prune=false,Delete=false` (§3 point 2), so the storage Application
  reports them as **requires pruning / skipped prune** (OutOfSync on those
  two objects) and leaves them running. That is the fence working, not a
  failure. Remove them only on the owner's say-so, deliberately (§3 point 3).
- Derived names moved with the value: services `landing-rw`/`landing-ro` and
  `catalog-rw`/`catalog-ro`, credentials secrets `landing-app`/`catalog-app`,
  PodMonitors `landing`/`catalog` (so the Prometheus `job` labels are
  `datalake-storage/landing` and `datalake-storage/catalog`), and the alert
  selectors and `cluster` labels. The PostgreSQL *database* inside the landing
  cluster is still `mon_data`.
- Anything outside this repo that still points at `mon-data-rw` keeps
  pointing at the OLD, broken cluster: the remote `ingest-env` secret's
  `PG_URL` (provisioned out-of-band when S3 lands) must use
  `landing-rw.datalake-storage:5432/mon_data` with the new cluster's
  `landing-app` credentials, and MLClient's writer connection has to be
  moved the same way. The new landing cluster starts empty. (Once
  `mlclient.enabled` is switched on, `mon_user`'s password comes from the
  remote key `landing-mon-user` instead and `landing-app` goes stale for that
  role: `docs/runbooks/mlclient.md` §7.)
- The read-only role is declarative: the landing `Cluster` creates
  `landing_ro` (`spec.managed.roles`) from the Secret `landing-ro`, which an
  `ExternalSecret` in `datalake-storage` materialises from the remote key
  `landing-ro` (`username` = `landing_ro`, `password`) in the `datalake`
  store — the same remote key Trino's own `landing-ro` ExternalSecret in
  `datalake-compute` reads. Provisioning that one remote secret is the whole
  job; there is no role-creation SQL.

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

- **Slack webhook (gate G3).** Alertmanager's `slack-datalake` receiver
  needs a real incoming-webhook URL, delivered the same `ExternalSecret`
  way as everything else here, once the owner provides one. The kind-only
  `echoReceiver` stand-in (`envs/prod/orchestration/values-kind.yaml`)
  proves the whole route/group/inhibit/receiver pipeline end-to-end without
  it; prod inherits the base `echoReceiver.enabled: false` and simply has no
  working receiver until this lands.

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

- **The missing database taint.** `db-0`/`db-1`/`db-2` carry the
  `pool=db`/`cpu=x86-64-v3`/`datalake.agh.edu.pl/role=database` labels but
  — confirmed live 2026-08-06,
  `kubectl get nodes -l pool=db -o jsonpath='{.items[*].spec.taints}'` →
  empty on all three — **not** the `dedicated=database:NoSchedule` taint
  the original platform brief described as already present. Reported as a
  platform-side regression on issue #3 (present 2026-08-05, gone
  2026-08-06). The storage tier's `tolerations` block is a harmless no-op
  until the taint returns. The compute tier compensates with an explicit
  `nodeAffinity` exclusion on `datalake.agh.edu.pl/role=database`
  (`envs/prod/compute/values.yaml`) so a Trino coordinator can't land on a
  database node and compete with Postgres for memory/IO in the meantime.
  Remove that compensating affinity once the platform confirms the taint is
  back — leaving it is harmless, but it's a workaround for a gap that
  shouldn't exist.

- **Storage class trade-off, unresolved.** No live StorageClass is both the
  fast default and expandable — confirmed live 2026-08-06: `cinder-perf`
  (default, fastest, `n.performance`) has `allowVolumeExpansion: false`;
  `csi-cinder-sc-retain` is expandable but is the untyped/slow cloud-default
  tier, and volumes keep their provisioned type forever (no migrating a live
  PVC to a different class later). We chose to size the full working set up
  front on `cinder-perf` rather than trade away IOPS for future
  expandability: landing DB 3×100Gi (300Gi, the July brief's figure; was
  40Gi per instance), catalog DB 2×5Gi (10Gi) — the datalake-storage
  storage quota must cover 310Gi, which this repo cannot verify — see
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
`lake` catalog, and both databases are backed up. **The ingest stays off**; what
has to be true before it goes on is at the end.

Everything is built for an S3 without STS: Lakekeeper, Trino and the ingest each
use a static key, and Lakekeeper hands out neither credentials nor request
signatures. Settings are in Git (`global.lake` in `envs/prod/compute/values.yaml`,
`backups` in `envs/prod/storage/values.yaml`); keys are only ever in Secrets in
`eso-secret-source-datalake`.

| Secret there | Properties | Used by |
|---|---|---|
| `lake-s3` | `access-key-id`, `secret-access-key` | Lakekeeper (stores its own encrypted copy), Trino, later the ingest |
| `lake-s3-ro` (only if Cyfronet offers read-only keys) | same | Trino, with `global.lake.readOnlyKey: true` |
| `db-backup-s3` | same | the database backups |

### 8.1 Ask Cyfronet first

| Question | If yes | If no or unknown |
|---|---|---|
| Is there STS (`AssumeRole`), on a patched Ceph (19.2.6 / 20.2.4 or later)? | Nothing changes on the day. Later it would allow short-lived keys per table: a change of the warehouse profile and of Trino's catalog, to be tested first. | The setup below, as it is. |
| Can we have a key that can only read? | Create `lake-s3-ro`, set `readOnlyKey: true`. The weekly compaction (`run-trino-maintenance`) writes through Trino and then fails: decide how it runs before the ingest goes on. Views work with a read-only key. | Trino holds the read-write key. Whoever may query Trino may also delete lake data; the network policies are the only fence. |
| Can the backups have a bucket that the lake's key cannot touch? By their guide every key of a PLGrid group can do everything in all of the group's buckets. | Use it. | A second bucket in the same group protects against mistakes, not against a leaked key. A separate PLGrid grant would. |
| Which bucket names, endpoint and region? | Bucket and key prefix are fixed for good when the warehouse is created. | Do not start. |
| Limits on objects? Their guide recommends at most 50 thousand per bucket and few objects under 1 MB. | | WAL archiving alone writes up to 288 small files a day per database (one every 5 minutes): about 9,000 for `catalog` in its 30 days. |
| When does the grant end, and who renews it? Writes stop at the end of a grant (at most 365 days). | Put the date in a calendar. | See 8.4: a database whose WAL cannot be archived fills its disk. |

### 8.2 The lake

Steps 1–4 change nothing that runs. Each step's check has to pass before the next.

**1. Bucket and key** — owner, in Cyfronet's panel. One bucket for the lake, one
for the backups.

**2. Key into the store** — whoever holds the key. Typed or pasted, so that it is
in no command line and no shell history:

```bash
umask 077; d=$(mktemp -d -p /dev/shm)
read -r  k && printf %s "$k" > "$d/access-key-id"
read -rs k && printf %s "$k" > "$d/secret-access-key"; unset k
kubectl -n eso-secret-source-datalake create secret generic lake-s3 --from-file="$d"; rm -r "$d"
```

- Check: `kubectl -n eso-secret-source-datalake describe secret lake-s3` lists both
  properties with a size above 0 (it does not print them).
- Rollback: delete the Secret. Nothing reads it yet.

**3. Bucket name into Git** — us, pull request: `global.lake.bucket` (and
`endpoint`, `region`, `keyPrefix` if they differ), `enabled` still `false`.

- Check: `helm template` of the compute tier is byte-identical before and after.
- Rollback: revert.

**4. Create the warehouse** — us, from a checkout of `main`, with kubectl on the
tenant cluster:

```bash
hack/lake-warehouse.sh ensure    # safe to repeat: changes nothing the second time
hack/lake-warehouse.sh verify    # writes, reads and deletes a small table
```

- Check: `ensure` says `created at s3://<bucket>/<prefix>`; Lakekeeper has then
  written, read and deleted a test object itself. `verify` ends with `OK`; it
  uses the ingest's image, library and settings. **This is the first contact with
  the real server. If it fails, stop here.** An error about a checksum or
  `Content-MD5`: set `global.lake.legacyMd5: true` and run `ensure` again.
- Rollback: none needed, an empty warehouse is not used by anything. If the bucket
  or prefix was wrong, delete it and repeat: `DELETE /management/v1/warehouse/<id>`,
  from a pod with the label `datalake.agh.edu.pl/lake-client: "true"` in
  `datalake-storage`. Lakekeeper refuses while a table exists or is being removed.

**5. Trino's `lake` catalog** — us, pull request: `global.lake.enabled: true`, and
`test_production_is_pinned_off` in `hack/tests/test_lake.py`. Merging deploys it.
Only after step 4: Trino would start without a warehouse, but not without the keys.

- Check:
  ```bash
  kubectl -n datalake-compute get externalsecret landing-ro-and-lake   # Ready
  kubectl -n datalake-compute rollout status deployment/trino-coordinator
  hack/lake-warehouse.sh verify --trino
  ```
  The last one reads through Trino what the ingest's library wrote, and fails if
  Trino can write while `readOnlyKey` is true, or cannot while it is false.
- While the new pod starts the old one keeps serving `landing`. For a few minutes
  the node needs room for both (2 CPU and 8Gi each).
- Rollback: set the gate back to `false`. Trino restarts with `landing` alone; the
  warehouse stays.

### 8.3 The database backups

Independent of 8.2. CloudNativePG 1.30 deprecates its built-in object-store backup
(removed in 1.32) and recommends the Barman Cloud plugin, so that is what the
chart uses.

**6. Install the plugin** — platform team, in `cnpg-system`, through their GitOps:
chart `plugin-barman-cloud` 0.9.0 (plugin v0.16.0) from
`https://cloudnative-pg.github.io/charts`. It needs CloudNativePG 1.30 or later and
cert-manager, and it brings a CRD and ClusterRoles, which our AppProject does not
allow us. If the AppProject lists allowed kinds, it must also allow `ObjectStore`
(`barmancloud.cnpg.io`) and `ScheduledBackup` (`postgresql.cnpg.io`).

- Check: `kubectl get crd objectstores.barmancloud.cnpg.io` and the plugin's
  Deployment in `cnpg-system` is available.
- Rollback: remove it, but only while step 8 is not done.

**7. Backup key into the store** — like step 2, Secret `db-backup-s3`.

**8. Switch the backups on** — us, pull request: `backups.bucket`,
`backups.enabled: true`, and the pin in `hack/tests/test_backups.py`. **This
restarts every instance of both databases, one after the other, with a switchover
each**: choose a quiet hour and tell whoever runs the collector.

- Check, for `landing` and `catalog`:
  ```bash
  kubectl -n datalake-storage get cluster,scheduledbackup,backup
  kubectl -n datalake-storage get cluster catalog \
    -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.message}{"\n"}{end}'
  ```
  Clusters healthy, `ContinuousArchiving=True`, and a first `Backup` `completed`
  within the hour (`immediate: true`). In Prometheus, both
  `barman_cloud_cloudnative_pg_io_last_available_backup_timestamp` and
  `cnpg_pg_stat_archiver_last_archived_time` exist for both jobs: the alerts were
  written from the documentation and have never seen the live metrics.
- Rollback: `backups.enabled: false`. The instances restart once more, archiving
  stops, and the files already in the bucket stay there.

**9. Restore once** — us. A backup that was never restored is a guess. Restore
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
  storage: {size: 5Gi, storageClass: cinder-perf}
  affinity:   # as on `catalog`
    nodeSelector: {pool: db}
    tolerations: [{key: dedicated, operator: Equal, value: database, effect: NoSchedule}]
  resources: {requests: {cpu: 250m, memory: 512Mi}, limits: {memory: 1Gi}}
  bootstrap: {recovery: {source: origin}}
  externalClusters:
    - name: origin
      plugin:
        name: barman-cloud.cloudnative-pg.io
        parameters: {barmanObjectName: catalog-backup, serverName: catalog}
```

- Check: the cluster becomes healthy, and
  `kubectl -n datalake-storage exec catalog-restore-1 -c postgres -- psql -d lakekeeper -Atc 'select warehouse_name from warehouse'`
  prints `default`.
- Clean up: delete the Cluster and the NetworkPolicy. `cinder-perf` keeps volumes:
  the released PersistentVolume has to be deleted too, with the owner's consent.
- In a real recovery the restored catalog is of no use without the Secret
  `lakekeeper-pg-encryption`: it encrypts the S3 key stored in the database.

### 8.4 When S3 refuses writes

`WALArchivingFailing` (critical) means a database is filling its own volume:
PostgreSQL keeps every WAL file it could not archive, and while anything is written
there is a new one of 16 MB at least every 5 minutes. `catalog` has 5Gi: that is
**about a day**, less under load.

1. The reason: `kubectl -n datalake-storage logs <primary> -c plugin-barman-cloud`.
   Expired grant, revoked key, full quota, or Cyfronet is down.
2. The time left: `cnpg_collector_pg_wal{value="size"}` against the volume.
3. If it cannot be fixed in time, set `backups.enabled: false` (8.3, step 8,
   rollback). The databases then run without backups: switch on again as soon as
   S3 is back. The new `ScheduledBackup` takes a fresh base backup at once; the
   gap in between cannot be restored to.

### 8.5 Changing a key

Create the new key first; the old one stays valid until step 5.

1. Owner: new key in Cyfronet's panel.
2. Replace the Secret: step 2 above, ending in
   `... create secret generic lake-s3 --from-file="$d" --dry-run=client -o yaml | kubectl replace -f -`.
3. `hack/lake-warehouse.sh rotate-keys`. Lakekeeper tries the new key first and
   keeps the old one if it does not work.
4. Trino reads its key when it starts:
   ```bash
   kubectl -n datalake-compute annotate externalsecret landing-ro-and-lake force-sync=$(date +%s) --overwrite
   kubectl -n datalake-compute rollout restart deployment/trino-coordinator
   ```
   Once the ingest is on, also change `S3_ACCESS_KEY` and `S3_SECRET_KEY` in the
   remote `ingest-env`: it has its own copy.
5. Owner: revoke the old key. Then `hack/lake-warehouse.sh verify --trino`: passing
   now proves that nothing uses the old one.

`db-backup-s3`: replace the Secret, annotate its ExternalSecret in
`datalake-storage` the same way, and watch `ContinuousArchiving` before revoking.

### 8.6 Not on S3 day: the ingest

`ingest.enabled` stays `false` until all of this is true:

- The open ingest fixes are merged (pull request #8). As it was written, retention
  deletes the only correct job statuses from the landing database.
- A new ingest image is built from a `main` that has them **and** the
  `apply-views` change that came with this section, and `images.ingest` points to it.
- The backups run and a restore has worked (steps 8 and 9): retention deletes.
- If Trino has the read-only key: there is another way to run the compaction.
- The remote Secret `ingest-env` exists. `S3_BUCKET` is `<bucket>/<keyPrefix>`,
  both parts, `S3_REGION` is `us-east-1`; the full list is in
  `envs/prod/orchestration/templates/external-secrets.yaml`.

Then the first nightly also creates the consumer's views. On an empty lake most
rare JDL fields have no column yet: the nightly serves those as NULL, names them in
its log, and picks each one up the night after it first appears. It fails if the
contract is really broken (a missing table, a missing column that is not a JDL
field, a field that every JDL has). `apply-views --strict` stays the gate for the
cutover of the ML consumer: it fails while anything is still served as such a NULL.

### 8.7 What was tested, and what only the real server can show

Tested 2026-12-22 with the release binaries, no cluster: Lakekeeper 0.12.2,
SeaweedFS 4.59 as the S3 server, PostgreSQL 16.16, Trino 480 (on Java 25) started with
the catalog files this chart renders, pyiceberg 0.11.1. That covers `ensure`, `verify`,
`rotate-keys` followed by revoking the old key, a read-only key, a missing key, a
missing warehouse, and `apply-views` on a day-one table. Barman 3.20.1 (the version
in the plugin's image) archived, backed up and restored a PostgreSQL 16 against the
same server.

Not shown by that, because SeaweedFS is not Ceph: whether Cyfronet's gateway accepts
the checksum headers of each client (Lakekeeper's own cannot be switched off),
multi-object delete with or without `Content-MD5`, multipart uploads of large
files, its limits and throttling, TLS, and how its keys and buckets are separated.
Step 4 tries the first two. Not tested anywhere: the backup plugin inside
CloudNativePG (Barman was called directly), the ML extraction against a warehouse
with static keys, and Lakekeeper's upgrade in the cluster.

## Trino sizing note (resolved, kept for history)

The kind harness pins Trino chart 1.40.0/appVersion 476 because the kind
host's virtualized CPU lacks AVX2/BMI2 (x86-64-v3). Real compute-tier nodes
(`ccs1.large`) are confirmed x86-64-v3, so `envs/prod/compute` pins the
newest chart (1.42.2/appVersion 480) directly — this was resolved during
Plan 5 Task 2, not deferred. No further re-evaluation needed unless the
platform changes the compute node flavor.
